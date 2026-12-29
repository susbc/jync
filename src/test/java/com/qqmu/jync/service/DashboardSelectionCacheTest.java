package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncTaskStore;

class DashboardSelectionCacheTest {

    private final ProjectRepository projects = mock(ProjectRepository.class);
    private final SyncProgressRepository progress = mock(SyncProgressRepository.class);
    private final SyncContextFactory configs = mock(SyncContextFactory.class);
    private final DashboardService service = new DashboardService(projects,
            mock(DatabaseConfigRepository.class), progress, mock(ChangeLogRepository.class),
            mock(EtlRunRepository.class), mock(EtlTaskRepository.class),
            mock(EtlBatchRepository.class), configs, mock(SyncTaskStore.class));

    @Test
    void onlyMissingOrChangedSelectionsAreReadInBoundedBatches() {
        var views = LongStream.rangeClosed(1, 201).mapToObj(id -> view(id, Instant.EPOCH)).toList();
        when(projects.findAllProjectViews()).thenReturn(views);
        SyncConfig selected = new SyncConfig();
        selected.getTables().add("orders");
        when(configs.parseConfigJson("one")).thenReturn(selected);
        when(projects.findSyncConfigsByIdIn(anyList())).thenAnswer(call -> {
            List<Long> ids = call.getArgument(0);
            assertThat(ids).hasSizeBetween(1, 200);
            return ids.stream().map(id -> new Config(id, Instant.EPOCH, "one")).toList();
        });
        var cold = service.collectWithoutActivity();
        assertThat(cold.getSyncedTableCount()).isEqualTo(201);
        assertThat(cold.getProjectSummaries()).extracting(row -> row.getProject().getId())
                .containsExactly(1L, 2L, 3L, 4L, 5L);
        verify(projects, times(2)).findSyncConfigsByIdIn(anyList());

        clearInvocations(projects);
        assertThat(service.collectWithoutActivity().getSyncedTableCount()).isEqualTo(201);
        verify(projects, never()).findSyncConfigsByIdIn(anyList());

        when(views.get(100).getUpdatedAt()).thenReturn(Instant.EPOCH.plusSeconds(1));
        service.collectWithoutActivity();
        verify(projects).findSyncConfigsByIdIn(List.of(101L));
    }

    @Test
    void aCachedLegacyEmptySelectionFollowsLiveCountsWhileExplicitEmptyStaysZero() {
        var first = view(1L, Instant.EPOCH);
        var second = view(2L, Instant.EPOCH);
        when(projects.findAllProjectViews()).thenReturn(List.of(first, second));
        when(projects.findSyncConfigsByIdIn(anyList())).thenReturn(List.of(
                new Config(2L, Instant.EPOCH, "none"), new Config(1L, Instant.EPOCH, null)));
        var none = new SyncConfig();
        none.setObjectSelectionExplicit(true);
        when(configs.parseConfigJson("none")).thenReturn(none);
        when(configs.parseConfigJson(null)).thenReturn(new SyncConfig());
        when(progress.countByObjectTypeGroupedByProject(ObjectType.TABLE))
                .thenReturn(List.of(new Object[]{1L, 3L}, new Object[]{2L, 10L}))
                .thenReturn(List.of(new Object[]{1L, 5L}, new Object[]{2L, 12L}));

        assertThat(service.collectWithoutActivity().getSyncedTableCount()).isEqualTo(3);
        assertThat(service.collectWithoutActivity().getSyncedTableCount()).isEqualTo(5);
        verify(projects).findSyncConfigsByIdIn(List.of(1L, 2L));
    }

    private ProjectRepository.ProjectView view(long id, Instant version) {
        var view = mock(ProjectRepository.ProjectView.class);
        when(view.getId()).thenReturn(id);
        when(view.getUpdatedAt()).thenReturn(version);
        return view;
    }

    private record Config(Long getId, Instant getUpdatedAt, String getSyncConfig)
            implements ProjectRepository.ConfigView {
    }
}
