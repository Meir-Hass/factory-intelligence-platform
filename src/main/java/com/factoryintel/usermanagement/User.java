package com.factoryintel.usermanagement;

import java.time.Instant;
import java.util.Objects;

/**
 * A system user with role-based access to the FI platform.
 *
 * <h2>Roles (broadest → narrowest)</h2>
 * <ol>
 *   <li>{@code ADMIN}              – full system administration.</li>
 *   <li>{@code PRODUCTION_MANAGER} – production floor KPIs + user management.</li>
 *   <li>{@code SUPERVISOR}         – mid-level oversight.</li>
 *   <li>{@code MAINTENANCE}        – machine health and maintenance logs.</li>
 *   <li>{@code OPERATOR}           – basic machine status viewing only.</li>
 * </ol>
 *
 * <p><b>Security note:</b> Passwords are stored in plain-text in this prototype.
 * A production implementation MUST hash them (e.g. BCrypt) before storage.
 */
public class User {

    private final String  userId;
    private       String  username;
    private       String  password;      // hash in production
    private       Role    role;
    private       String  email;
    private       String  fullName;
    private       String  facilityId;
    private       boolean active;
    private final Instant createdAt;
    private       Instant lastLoginAt;

    /** Access roles available in the FI platform. */
    public enum Role {
        ADMIN, PRODUCTION_MANAGER, SUPERVISOR, MAINTENANCE, OPERATOR
    }

    /** Minimal constructor. */
    public User(String userId, String username, String password, Role role) {
        this.userId    = Objects.requireNonNull(userId,   "userId must not be null");
        this.username  = Objects.requireNonNull(username, "username must not be null");
        this.password  = Objects.requireNonNull(password, "password must not be null");
        this.role      = Objects.requireNonNull(role,     "role must not be null");
        this.active    = true;
        this.createdAt = Instant.now();
    }

    /** Full constructor including contact / facility details. */
    public User(String userId, String username, String password, Role role,
                String email, String fullName, String facilityId) {
        this(userId, username, password, role);
        this.email      = email;
        this.fullName   = fullName;
        this.facilityId = facilityId;
    }

    // ── Authentication ────────────────────────────────────────────────────────

    /**
     * Verifies the supplied password against the stored credential.
     * Use constant-time comparison and hashing in production.
     */
    public boolean verifyPassword(String inputPassword) {
        return this.password.equals(inputPassword);
    }

    public void updatePassword(String newPassword) {
        this.password = Objects.requireNonNull(newPassword);
    }

    /** Stamps the current time as the user's last login. */
    public void updateLastLogin() { this.lastLoginAt = Instant.now(); }

    // ── Authorization ─────────────────────────────────────────────────────────

    /**
     * Checks whether the user's role grants the named permission.
     *
     * <p>Permission strings: {@code "<area>:<action>"}, e.g.
     * {@code "machines:view"}, {@code "maintenance:log"}, {@code "config:view"}.
     */
    public boolean hasPermission(String permission) {
        if (permission == null) return false;
        return switch (role) {
            case ADMIN -> true;
            case PRODUCTION_MANAGER ->
                permission.startsWith("machines:") ||
                permission.startsWith("capacity:")  ||
                permission.startsWith("users:")     ||
                permission.startsWith("config:");
            case SUPERVISOR ->
                permission.startsWith("machines:") ||
                permission.startsWith("capacity:");
            case MAINTENANCE ->
                permission.equals("machines:view")    ||
                permission.equals("maintenance:log")  ||
                permission.equals("maintenance:view");
            case OPERATOR ->
                permission.equals("machines:view");
        };
    }

    public boolean isAdmin()             { return role == Role.ADMIN; }
    public boolean isProductionManager() { return role == Role.PRODUCTION_MANAGER; }
    public boolean isMaintenance()       { return role == Role.MAINTENANCE; }

    // ── Getters ───────────────────────────────────────────────────────────────
    public String  getUserId()      { return userId; }
    public String  getUsername()    { return username; }
    public Role    getRole()        { return role; }
    public String  getEmail()       { return email; }
    public String  getFullName()    { return fullName; }
    public String  getFacilityId()  { return facilityId; }
    public boolean isActive()       { return active; }
    public Instant getCreatedAt()   { return createdAt; }
    public Instant getLastLoginAt() { return lastLoginAt; }

    // ── Setters ───────────────────────────────────────────────────────────────
    public void setUsername(String u)   { this.username   = u; }
    public void setRole(Role r)         { this.role       = r; }
    public void setEmail(String e)      { this.email      = e; }
    public void setFullName(String n)   { this.fullName   = n; }
    public void setFacilityId(String f) { this.facilityId = f; }
    public void setActive(boolean a)    { this.active     = a; }

    @Override
    public String toString() {
        return "User{id='" + userId + "', username='" + username
                + "', role=" + role + ", active=" + active + '}';
    }
}
