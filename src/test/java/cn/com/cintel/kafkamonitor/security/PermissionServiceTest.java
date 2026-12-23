package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.repository.PermissionRepository;
import cn.com.cintel.kafkamonitor.repository.RolePermissionRepository;
import cn.com.cintel.kafkamonitor.repository.RoleRepository;
import cn.com.cintel.kafkamonitor.repository.UserRoleRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** 纯单测：假时钟驱动 TTL 命中/过期边界，user/role 变更失效，主构造器默认系统时钟。 */
class PermissionServiceTest {

    private static final long TTL_MS = 60_000L;

    private final AtomicLong now = new AtomicLong(0);
    private UserRoleRepository userRoleRepository;
    private RoleRepository roleRepository;
    private RolePermissionRepository rolePermissionRepository;
    private PermissionRepository permissionRepository;
    private PermissionService service;

    @BeforeEach
    void setUp() {
        userRoleRepository = mock(UserRoleRepository.class);
        roleRepository = mock(RoleRepository.class);
        rolePermissionRepository = mock(RolePermissionRepository.class);
        permissionRepository = mock(PermissionRepository.class);
        service = new PermissionService(userRoleRepository, roleRepository,
                rolePermissionRepository, permissionRepository, now::get);
    }

    @Test
    void ttlHitAndExactExpiryBoundaryReloads() {
        when(permissionRepository.findPermCodesByUserId(1L))
                .thenReturn(List.of("A"), List.of("A", "B"));

        assertEquals(Set.of("A"), service.permissionsOf(1L));
        now.set(TTL_MS - 1);
        assertEquals(Set.of("A"), service.permissionsOf(1L));
        verify(permissionRepository, times(1)).findPermCodesByUserId(1L);

        // expireAt == now 视为过期，重新打库
        now.set(TTL_MS);
        assertEquals(Set.of("A", "B"), service.permissionsOf(1L));
        verify(permissionRepository, times(2)).findPermCodesByUserId(1L);

        now.set(2 * TTL_MS - 1);
        assertEquals(Set.of("A", "B"), service.permissionsOf(1L));
        verify(permissionRepository, times(2)).findPermCodesByUserId(1L);
    }

    @Test
    void setUserRolesInvalidatesOnlyTargetUser() {
        when(permissionRepository.findPermCodesByUserId(1L))
                .thenReturn(List.of("A"), List.of("C"));
        when(permissionRepository.findPermCodesByUserId(2L)).thenReturn(List.of("B"));

        assertEquals(Set.of("A"), service.permissionsOf(1L));
        assertEquals(Set.of("B"), service.permissionsOf(2L));

        service.setUserRoles(1L, List.of(2L));
        verify(userRoleRepository).deleteByUserId(1L);
        verify(userRoleRepository).save(any());

        assertEquals(Set.of("C"), service.permissionsOf(1L));
        assertEquals(Set.of("B"), service.permissionsOf(2L));
        verify(permissionRepository, times(2)).findPermCodesByUserId(1L);
        verify(permissionRepository, times(1)).findPermCodesByUserId(2L);
    }

    @Test
    void setRolePermissionsClearsAllUsers() {
        when(permissionRepository.findPermCodesByUserId(1L))
                .thenReturn(List.of("A"), List.of("A", "NEW"));
        when(permissionRepository.findPermCodesByUserId(2L))
                .thenReturn(List.of("B"), List.of("B", "NEW"));

        assertEquals(Set.of("A"), service.permissionsOf(1L));
        assertEquals(Set.of("B"), service.permissionsOf(2L));

        service.setRolePermissions(3L, List.of(4L));
        verify(rolePermissionRepository).deleteByRoleId(3L);
        verify(rolePermissionRepository).save(any());

        assertEquals(Set.of("A", "NEW"), service.permissionsOf(1L));
        assertEquals(Set.of("B", "NEW"), service.permissionsOf(2L));
        verify(permissionRepository, times(2)).findPermCodesByUserId(1L);
        verify(permissionRepository, times(2)).findPermCodesByUserId(2L);
    }

    @Test
    void nullUserIdAndMainConstructorSemantics() {
        assertEquals(Set.of(), service.permissionsOf(null));
        assertEquals(List.of(), service.rolesOf(null));
        verifyNoInteractions(permissionRepository);

        when(permissionRepository.findPermCodesByUserId(7L)).thenReturn(List.of("X"));
        PermissionService defaultClock = new PermissionService(userRoleRepository, roleRepository,
                rolePermissionRepository, permissionRepository);
        assertEquals(Set.of("X"), defaultClock.permissionsOf(7L));
        assertEquals(Set.of("X"), defaultClock.permissionsOf(7L));
        verify(permissionRepository, times(1)).findPermCodesByUserId(7L);
    }
}
