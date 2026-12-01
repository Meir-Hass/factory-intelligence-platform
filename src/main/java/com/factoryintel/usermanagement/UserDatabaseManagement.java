package com.factoryintel.usermanagement;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * In-memory user database management service.
 *
 * <p>Manages CRUD operations and authentication for {@link User} accounts.
 * All operations are thread-safe.
 *
 * <h2>Storage</h2>
 * Two {@link ConcurrentHashMap}s provide O(1) lookup by user ID and by
 * username:
 * <pre>
 *   userDatabase  : userId   → User
 *   usernameIndex : username → User
 * </pre>
 *
 * <p>For production, these would back onto the PostgreSQL {@code users} table
 * seeded by {@code docker/postgres-init.sql}.
 */
public class UserDatabaseManagement {

    private static final Logger LOG =
            Logger.getLogger(UserDatabaseManagement.class.getName());

    private final Map<String, User> userDatabase  = new ConcurrentHashMap<>();
    private final Map<String, User> usernameIndex = new ConcurrentHashMap<>();
    private final AtomicInteger     nextUserId    = new AtomicInteger(1000);

    // ── Add / Remove ──────────────────────────────────────────────────────────

    /**
     * Creates and registers a new user.
     *
     * @param username unique login name (non-blank)
     * @param password raw password (non-blank; hash in production)
     * @param role     access role
     * @return the created {@link User}, or {@code null} if username is taken
     *         or parameters are invalid
     */
    public User addUser(String username, String password, User.Role role) {
        if (username == null || username.isBlank() ||
            password == null || password.isBlank() || role == null) {
            LOG.warning("[UserDB] addUser rejected – invalid parameters.");
            return null;
        }
        if (usernameExists(username)) {
            LOG.warning("[UserDB] addUser rejected – username '" + username
                    + "' already exists.");
            return null;
        }
        String userId = generateUserId();
        User user = new User(userId, username, password, role);
        userDatabase.put(userId, user);
        usernameIndex.put(username, user);
        LOG.info("[UserDB] Created user '" + username + "' (id=" + userId
                + ", role=" + role + ").");
        return user;
    }

    /**
     * Creates a user with full contact details.
     *
     * @param username   unique login name
     * @param password   raw password
     * @param role       access role
     * @param email      contact email (may be {@code null})
     * @param fullName   display name (may be {@code null})
     * @param facilityId facility identifier (may be {@code null})
     * @return the created {@link User}, or {@code null} on failure
     */
    public User addUser(String username, String password, User.Role role,
                        String email, String fullName, String facilityId) {
        User user = addUser(username, password, role);
        if (user == null) return null;
        user.setEmail(email);
        user.setFullName(fullName);
        user.setFacilityId(facilityId);
        return user;
    }

    /**
     * Permanently removes a user from the system.
     *
     * @param userId ID of the user to remove
     * @return {@code true} if found and removed
     */
    public boolean removeUser(String userId) {
        User user = userDatabase.remove(userId);
        if (user == null) {
            LOG.warning("[UserDB] removeUser – id '" + userId + "' not found.");
            return false;
        }
        usernameIndex.remove(user.getUsername());
        LOG.info("[UserDB] Removed user '" + user.getUsername() + "'.");
        return true;
    }

    // ── Access Level Management ───────────────────────────────────────────────

    /**
     * Changes a user's access role.
     *
     * @param userId  user to update
     * @param newRole new role to assign
     * @return {@code true} if updated successfully
     */
    public boolean setAccessLevel(String userId, User.Role newRole) {
        if (newRole == null) return false;
        User user = userDatabase.get(userId);
        if (user == null) {
            LOG.warning("[UserDB] setAccessLevel – id '" + userId + "' not found.");
            return false;
        }
        User.Role old = user.getRole();
        user.setRole(newRole);
        LOG.info("[UserDB] Changed role of '" + user.getUsername()
                + "' from " + old + " to " + newRole + ".");
        return true;
    }

    /**
     * Returns a user's current access role.
     *
     * @param userId user to query
     * @return the user's role, or {@code null} if not found
     */
    public User.Role getAccessLevel(String userId) {
        User u = userDatabase.get(userId);
        return u != null ? u.getRole() : null;
    }

    // ── View / Query ──────────────────────────────────────────────────────────

    /** @return immutable list of all users (active and inactive) */
    public List<User> viewAllUsers() {
        return Collections.unmodifiableList(new ArrayList<>(userDatabase.values()));
    }

    /** @return all users with the given role */
    public List<User> getUsersByRole(User.Role role) {
        if (role == null) return Collections.emptyList();
        return userDatabase.values().stream()
                .filter(u -> u.getRole() == role)
                .collect(Collectors.toUnmodifiableList());
    }

    /** @return the user with the given ID, or {@code null} */
    public User getUserById(String userId) { return userDatabase.get(userId); }

    /** @return the user with the given username, or {@code null} */
    public User getUserByUsername(String username) {
        return usernameIndex.get(username);
    }

    /** @return total number of registered users */
    public int getUserCount() { return userDatabase.size(); }

    // ── Authentication ────────────────────────────────────────────────────────

    /**
     * Authenticates a user with username and password.
     *
     * <p>Returns the {@link User} only if the account exists, is active, and
     * the password matches.  Stamps {@link User#updateLastLogin()} on success.
     *
     * @param username login username
     * @param password raw password
     * @return authenticated user, or {@code null} on failure
     */
    public User authenticate(String username, String password) {
        User user = usernameIndex.get(username);
        if (user == null) {
            LOG.warning("[UserDB] Auth failed – unknown username '" + username + "'.");
            return null;
        }
        if (!user.isActive()) {
            LOG.warning("[UserDB] Auth failed – account '" + username + "' inactive.");
            return null;
        }
        if (!user.verifyPassword(password)) {
            LOG.warning("[UserDB] Auth failed – wrong password for '" + username + "'.");
            return null;
        }
        user.updateLastLogin();
        LOG.info("[UserDB] User '" + username + "' authenticated.");
        return user;
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private String generateUserId() {
        return "USER-" + nextUserId.getAndIncrement();
    }

    /**
     * @param username username to check (case-sensitive)
     * @return {@code true} if the username is already registered
     */
    public boolean usernameExists(String username) {
        return usernameIndex.containsKey(username);
    }
}
