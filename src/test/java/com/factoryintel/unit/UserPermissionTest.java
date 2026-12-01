package com.factoryintel.unit;

import com.factoryintel.usermanagement.User;
import com.factoryintel.usermanagement.User.Role;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link User#hasPermission(String)}.
 *
 * <p>Covers every role in the RBAC matrix:
 * <pre>
 *   ADMIN              – all permissions granted
 *   PRODUCTION_MANAGER – machines:*, capacity:*, users:*, config:*
 *   SUPERVISOR         – machines:*, capacity:*
 *   MAINTENANCE        – machines:view, maintenance:log, maintenance:view (exact)
 *   OPERATOR           – machines:view only
 * </pre>
 *
 * No Docker / external infrastructure required.
 */
@DisplayName("User RBAC permission matrix")
class UserPermissionTest {

    // ── helpers ───────────────────────────────────────────────────────────────

    private static User user(Role role) {
        return new User("u1", "testuser", "pwd", role);
    }

    // ── ADMIN ─────────────────────────────────────────────────────────────────

    @Nested
    @DisplayName("ADMIN role")
    class AdminTests {

        private final User admin = user(Role.ADMIN);

        @Test @DisplayName("has machines:view")
        void machinesView()     { assertTrue(admin.hasPermission("machines:view")); }

        @Test @DisplayName("has maintenance:log")
        void maintenanceLog()   { assertTrue(admin.hasPermission("maintenance:log")); }

        @Test @DisplayName("has config:edit")
        void configEdit()       { assertTrue(admin.hasPermission("config:edit")); }

        @Test @DisplayName("has users:delete")
        void usersDelete()      { assertTrue(admin.hasPermission("users:delete")); }

        @Test @DisplayName("has capacity:override")
        void capacityOverride() { assertTrue(admin.hasPermission("capacity:override")); }

        @Test @DisplayName("null permission returns false")
        void nullPermission()   { assertFalse(admin.hasPermission(null)); }

        @Test @DisplayName("isAdmin() returns true")
        void isAdmin()          { assertTrue(admin.isAdmin()); }
    }

    // ── PRODUCTION_MANAGER ────────────────────────────────────────────────────

    @Nested
    @DisplayName("PRODUCTION_MANAGER role")
    class ProductionManagerTests {

        private final User pm = user(Role.PRODUCTION_MANAGER);

        @Test @DisplayName("has machines:view")
        void machinesView()     { assertTrue(pm.hasPermission("machines:view")); }

        @Test @DisplayName("has machines:admin")
        void machinesAdmin()    { assertTrue(pm.hasPermission("machines:admin")); }

        @Test @DisplayName("has capacity:plan")
        void capacityPlan()     { assertTrue(pm.hasPermission("capacity:plan")); }

        @Test @DisplayName("has users:manage")
        void usersManage()      { assertTrue(pm.hasPermission("users:manage")); }

        @Test @DisplayName("has config:view")
        void configView()       { assertTrue(pm.hasPermission("config:view")); }

        @Test @DisplayName("does NOT have maintenance:log")
        void noMaintenanceLog() { assertFalse(pm.hasPermission("maintenance:log")); }

        @Test @DisplayName("does NOT have maintenance:view")
        void noMaintenanceView(){ assertFalse(pm.hasPermission("maintenance:view")); }

        @Test @DisplayName("isProductionManager() returns true")
        void isProductionManager() { assertTrue(pm.isProductionManager()); }

        @Test @DisplayName("isAdmin() returns false")
        void isNotAdmin()       { assertFalse(pm.isAdmin()); }
    }

    // ── SUPERVISOR ────────────────────────────────────────────────────────────

    @Nested
    @DisplayName("SUPERVISOR role")
    class SupervisorTests {

        private final User sup = user(Role.SUPERVISOR);

        @Test @DisplayName("has machines:view")
        void machinesView()     { assertTrue(sup.hasPermission("machines:view")); }

        @Test @DisplayName("has capacity:view")
        void capacityView()     { assertTrue(sup.hasPermission("capacity:view")); }

        @Test @DisplayName("does NOT have users:manage")
        void noUsers()          { assertFalse(sup.hasPermission("users:manage")); }

        @Test @DisplayName("does NOT have config:view")
        void noConfig()         { assertFalse(sup.hasPermission("config:view")); }

        @Test @DisplayName("does NOT have maintenance:log")
        void noMaintenance()    { assertFalse(sup.hasPermission("maintenance:log")); }
    }

    // ── MAINTENANCE ───────────────────────────────────────────────────────────

    @Nested
    @DisplayName("MAINTENANCE role")
    class MaintenanceTests {

        private final User maint = user(Role.MAINTENANCE);

        @Test @DisplayName("has machines:view (exact)")
        void machinesView()     { assertTrue(maint.hasPermission("machines:view")); }

        @Test @DisplayName("has maintenance:log (exact)")
        void maintenanceLog()   { assertTrue(maint.hasPermission("maintenance:log")); }

        @Test @DisplayName("has maintenance:view (exact)")
        void maintenanceView()  { assertTrue(maint.hasPermission("maintenance:view")); }

        @Test @DisplayName("does NOT have machines:admin (wildcard does not apply)")
        void noMachinesAdmin()  { assertFalse(maint.hasPermission("machines:admin")); }

        @Test @DisplayName("does NOT have capacity:view")
        void noCapacity()       { assertFalse(maint.hasPermission("capacity:view")); }

        @Test @DisplayName("does NOT have users:manage")
        void noUsers()          { assertFalse(maint.hasPermission("users:manage")); }

        @Test @DisplayName("isMaintenance() returns true")
        void isMaintenance()    { assertTrue(maint.isMaintenance()); }
    }

    // ── OPERATOR ──────────────────────────────────────────────────────────────

    @Nested
    @DisplayName("OPERATOR role")
    class OperatorTests {

        private final User op = user(Role.OPERATOR);

        @Test @DisplayName("has machines:view")
        void machinesView()     { assertTrue(op.hasPermission("machines:view")); }

        @Test @DisplayName("does NOT have machines:admin")
        void noMachinesAdmin()  { assertFalse(op.hasPermission("machines:admin")); }

        @Test @DisplayName("does NOT have capacity:view")
        void noCapacity()       { assertFalse(op.hasPermission("capacity:view")); }

        @Test @DisplayName("does NOT have maintenance:view")
        void noMaintenance()    { assertFalse(op.hasPermission("maintenance:view")); }

        @Test @DisplayName("does NOT have users:manage")
        void noUsers()          { assertFalse(op.hasPermission("users:manage")); }

        @Test @DisplayName("does NOT have config:view")
        void noConfig()         { assertFalse(op.hasPermission("config:view")); }

        @Test @DisplayName("null permission returns false")
        void nullPermission()   { assertFalse(op.hasPermission(null)); }

        @Test @DisplayName("empty-string permission returns false")
        void emptyPermission()  { assertFalse(op.hasPermission("")); }
    }

    // ── Cross-role invariants ─────────────────────────────────────────────────

    @Nested
    @DisplayName("Cross-role invariants")
    class CrossRoleTests {

        @Test @DisplayName("newly created user is active by default")
        void newUserIsActive() {
            User u = user(Role.OPERATOR);
            assertTrue(u.isActive());
        }

        @Test @DisplayName("setActive(false) reflects in isActive()")
        void deactivatedUser() {
            User u = user(Role.OPERATOR);
            u.setActive(false);
            assertFalse(u.isActive());
            // NOTE: hasPermission() itself does not check active;
            // DashboardAPI is responsible for rejecting inactive sessions.
        }

        @Test @DisplayName("password verification")
        void passwordVerification() {
            User u = new User("u2", "alice", "s3cr3t", Role.SUPERVISOR);
            assertTrue(u.verifyPassword("s3cr3t"));
            assertFalse(u.verifyPassword("wrong"));
        }

        @Test @DisplayName("updatePassword changes credential")
        void updatePassword() {
            User u = new User("u3", "bob", "old", Role.OPERATOR);
            u.updatePassword("new");
            assertFalse(u.verifyPassword("old"));
            assertTrue(u.verifyPassword("new"));
        }
    }
}
