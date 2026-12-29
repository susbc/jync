package com.qqmu.jync.service;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.ActivityTotals;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.Getter;
import lombok.Setter;

/** Computes the dashboard overview by querying current state; nothing is precomputed. */
@Service
public class DashboardService {

    /** Row ceiling for the two dashboard lists, so growing data never stretches the page. */
    private static final int OVERVIEW_ROWS = 5;

    /** Hours the trend chart covers, including the one in progress. */
    static final int SERIES_HOURS = 24;

    private final ChangeLogRepository changeLogRepository;

    private static final DateTimeFormatter HOUR_LABEL =
            DateTimeFormatter.ofPattern("HH:mm", Locale.ROOT);

    private final ProjectRepository projectRepository;
    private final DatabaseConfigRepository databaseConfigRepository;
    private final SyncProgressRepository progressRepository;
    private final EtlRunRepository etlRunRepository;
    private final EtlTaskRepository etlTaskRepository;
    private final EtlBatchRepository etlBatchRepository;
    private final SyncContextFactory contextFactory;
    private final SyncTaskStore taskStore;

    /**
     * Config-derived selection facts, keyed by project id and validated against
     * {@code updatedAt}: the dashboard (live poll included) used to parse every project's
     * sync_config JSON on every tick.
     */
    private record SelectionInfo(Instant updatedAt, int tables, boolean explicit) {
        long selected(long tracked) {
            // An empty legacy selection means all tracked tables. An explicit empty one means none.
            return tables == 0 && !explicit ? tracked : tables;
        }
    }

    // Limit both the IN list and the number of large JSON values materialized at once.
    private static final int CONFIG_BATCH_SIZE = 200;
    private final Map<Long, SelectionInfo> selectionCache = new ConcurrentHashMap<>();

    private long selectedTableCount(List<ProjectRepository.ProjectView> views,
                                    Map<Long, Long> tracked) {
        Set<Long> liveIds = new HashSet<>();
        List<Long> misses = new ArrayList<>();
        long total = 0;
        for (ProjectRepository.ProjectView view : views) {
            Long id = view.getId();
            liveIds.add(id);
            SelectionInfo cached = selectionCache.get(id);
            if (cached != null && cached.updatedAt().equals(view.getUpdatedAt())) {
                total += cached.selected(tracked.getOrDefault(id, 0L));
            } else {
                misses.add(id);
            }
        }
        selectionCache.keySet().retainAll(liveIds);
        for (int start = 0; start < misses.size(); start += CONFIG_BATCH_SIZE) {
            List<Long> ids = misses.subList(start, Math.min(start + CONFIG_BATCH_SIZE, misses.size()));
            for (ProjectRepository.ConfigView row : projectRepository.findSyncConfigsByIdIn(ids)) {
                SyncConfig config = contextFactory.parseConfigJson(row.getSyncConfig());
                SelectionInfo info = new SelectionInfo(row.getUpdatedAt(), config.getTables().size(),
                        config.isObjectSelectionExplicit());
                if (info.updatedAt() != null) {
                    selectionCache.put(row.getId(), info);
                }
                total += info.selected(tracked.getOrDefault(row.getId(), 0L));
            }
        }
        return total;
    }

    public DashboardService(ProjectRepository projectRepository,
                            DatabaseConfigRepository databaseConfigRepository,
                            SyncProgressRepository progressRepository,
                            ChangeLogRepository changeLogRepository,
                            EtlRunRepository etlRunRepository,
                            EtlTaskRepository etlTaskRepository,
                            EtlBatchRepository etlBatchRepository,
                            SyncContextFactory contextFactory,
                            SyncTaskStore taskStore) {
        this.projectRepository = projectRepository;
        this.databaseConfigRepository = databaseConfigRepository;
        this.progressRepository = progressRepository;
        this.changeLogRepository = changeLogRepository;
        this.etlRunRepository = etlRunRepository;
        this.etlTaskRepository = etlTaskRepository;
        this.etlBatchRepository = etlBatchRepository;
        this.contextFactory = contextFactory;
        this.taskStore = taskStore;
    }

    @Transactional(readOnly = true)
    public Stats collect() {
        return collect(Instant.now(), true);
    }

    /** The 10-second live-stats fragment does not render the activity feed; skip its query. */
    @Transactional(readOnly = true)
    public Stats collectWithoutActivity() {
        return collect(Instant.now(), false);
    }

    Stats collect(Instant now) {
        return collect(now, true);
    }

    Stats collect(Instant now, boolean includeRecentChanges) {
        Stats stats = new Stats();
        stats.setProjectCount(projectRepository.count());
        stats.setEnabledProjectCount(projectRepository.countByEnabledTrue());
        // The second job family: ETL runs from its own table and must not hide behind the
        // real-time count.
        // Rows stay the table count; the enabled tile counts schedules, so an enabled batch is
        // one job even though its members are disabled and never trigger on their own.
        stats.setEtlTaskCount(etlTaskRepository.count());
        stats.setEnabledEtlTaskCount(
                etlTaskRepository.countByEnabledTrue() + etlBatchRepository.countByEnabledTrue());
        stats.setDatabaseCount(databaseConfigRepository.count());

        // Scalars only: the live dashboard used to select every project's sync_config LOB
        // (tens of KB each) on every 10-second poll just to read id/name/description/enabled.
        List<ProjectRepository.ProjectView> views = projectRepository.findAllProjectViews();

        // Tracked-table counts for every project in ONE grouped query. Reused both for the
        // synced-tables total below and for the per-project overview rows, instead of issuing
        // one findByProjectIdAndObjectType per project (twice over).
        Map<Long, Long> trackedCountByProject = new HashMap<>();
        for (Object[] row : progressRepository.countByObjectTypeGroupedByProject(ObjectType.TABLE)) {
            trackedCountByProject.put((Long) row[0], (Long) row[1]);
        }

        stats.setSyncedTableCount(selectedTableCount(views, trackedCountByProject));

        // The tile and the trend chart both say "the last 24 hours", so they must count the same
        // window: the chart's 24 hourly buckets, the last of which is the hour in progress.
        // The chart draws two lines — the change log (real-time sync) and the ETL run history —
        // so the tile above it is their sum. Counting only the change log left an ETL-only
        // server showing "0 changes" under a chart whose ETL line was plainly not flat.
        Instant windowStart = seriesStart(now);
        stats.addActivity(changeLogRepository.activityTotalsBetween(windowStart, now));
        stats.addActivity(etlRunRepository.activityTotalsBetween(windowStart, now));

        stats.setErrorTaskCount(taskStore.countByStatus(TaskStatus.ERROR));
        if (includeRecentChanges) {
            stats.setRecentChanges(recentChanges());
        }

        // Only the rows actually shown (the first five) need per-project data, so slice first
        // and batch-fetch their tasks and row totals — the old code built every project's row
        // then threw the rest away, one query per project each.
        List<ProjectRepository.ProjectView> overview = views.subList(0,
                Math.min(OVERVIEW_ROWS, views.size()));
        List<Long> overviewIds = overview.stream().map(ProjectRepository.ProjectView::getId).toList();
        Map<Long, SyncTask> taskByProject = taskStore.findByProjectIds(overviewIds);

        Map<Long, Long> rowsByProject = new HashMap<>();
        if (!overviewIds.isEmpty()) {
            // sync_progress.rows_synced_total is the running delivered-rows total by table;
            // grouping this small table avoids scanning the append-only change_log history
            // on every 10-second live-stats poll.
            for (Object[] row : progressRepository.sumRowsSyncedByProjectIds(overviewIds)) {
                rowsByProject.put(((Number) row[0]).longValue(),
                        ((Number) row[1]).longValue());
            }
        }

        List<ProjectSummary> summaries = new ArrayList<>(overview.size());
        for (ProjectRepository.ProjectView view : overview) {
            Project project = new Project();
            project.setId(view.getId());
            project.setName(view.getName());
            project.setDescription(view.getDescription());
            project.setEnabled(view.getEnabled());
            project.setUpdatedAt(view.getUpdatedAt());
            ProjectSummary summary = new ProjectSummary();
            summary.setProject(project);
            summary.setTask(taskByProject.get(project.getId()));
            summary.setTrackedTableCount(
                    trackedCountByProject.getOrDefault(project.getId(), 0L).intValue());
            summary.setTotalRowsSynced(rowsByProject.getOrDefault(project.getId(), 0L));
            summaries.add(summary);
        }
        // Same rule as the activity feed: five rows keep the card a fixed height no matter
        // how many projects exist; the card header links to the paged full list.
        stats.setProjectSummaries(summaries);
        return stats;
    }

    /**
     * The few newest entries, for the dashboard feed. Split out of {@link #collect()} so the
     * feed's 10s poll costs one indexed query instead of recomputing every tile.
     */
    @Transactional(readOnly = true)
    public List<ChangeLog> recentChanges() {
        return changeLogRepository.findTop10ByOrderByOccurredAtDesc();
    }

    /**
     * The trend chart's 24 hourly buckets, oldest first, ending with the hour in progress.
     *
     * <p>Quiet hours are zeros rather than gaps: dropping them would let the newest point sit
     * days back while the axis still claimed "the last 24 hours".
     *
     * <p>Each line reads its own table. The sync line is the change log — every row of it,
     * including the {@code INFO} entries that carry the CDC window summaries — and the ETL line
     * is the ETL run history. Borrowing the change log's {@code INFO} rows for the ETL line drew
     * ETL traffic for anyone who had never created an ETL task.
     */
    @Transactional(readOnly = true)
    public MultiSeriesActivity activitySeries() {
        return multiSeriesActivitySeries(Instant.now());
    }

    /** The first hour of the window both the trend chart and the "Changes (24h)" tile cover. */
    static Instant seriesStart(Instant now) {
        return now.truncatedTo(ChronoUnit.HOURS).minus(SERIES_HOURS - 1, ChronoUnit.HOURS);
    }

    @Transactional(readOnly = true)
    MultiSeriesActivity multiSeriesActivitySeries(Instant now) {
        Instant start = seriesStart(now);

        Map<Instant, long[]> syncByHour = new HashMap<>();
        Map<Instant, long[]> etlByHour = new HashMap<>();

        for (Object[] row : changeLogRepository.hourlySeriesBetween(start, now)) {
            Instant hour = hourOf(row);
            long changes = ((Number) row[4]).longValue();
            long rows = ((Number) row[5]).longValue();
            syncByHour.merge(hour, new long[] {changes, rows},
                    (left, right) -> new long[] {left[0] + right[0], left[1] + right[1]});
        }

        // One run is one execution: the count is how many times a task ran, and the rows are
        // what those runs put into the target. A failed run counts too — it is activity.
        // Bucketed in SQL like the change-log series above: loading every run entity made
        // this the dashboard's largest ten-second poll cost on a dense deployment.
        for (Object[] row : etlRunRepository.hourlySeriesBetween(start, now)) {
            Instant hour = hourOf(row);
            long runs = ((Number) row[4]).longValue();
            long rows = ((Number) row[5]).longValue();
            etlByHour.merge(hour, new long[] {runs, rows},
                    (left, right) -> new long[] {left[0] + right[0], left[1] + right[1]});
        }

        ZoneId zone = ZoneId.systemDefault();
        List<SeriesPoint> points = new ArrayList<>(SERIES_HOURS);
        long totalSyncChanges = 0, totalSyncRows = 0;
        long totalEtlChanges = 0, totalEtlRows = 0;

        for (int i = 0; i < SERIES_HOURS; i++) {
            Instant hour = start.plus(i, ChronoUnit.HOURS);
            long[] sync = syncByHour.get(hour);
            long[] etl = etlByHour.get(hour);
            long syncChanges = sync == null ? 0 : sync[0];
            long syncRows = sync == null ? 0 : sync[1];
            long etlChanges = etl == null ? 0 : etl[0];
            long etlRows = etl == null ? 0 : etl[1];
            points.add(new SeriesPoint(HOUR_LABEL.format(hour.atZone(zone)),
                    syncChanges, syncRows, etlChanges, etlRows));
            totalSyncChanges += syncChanges;
            totalSyncRows += syncRows;
            totalEtlChanges += etlChanges;
            totalEtlRows += etlRows;
        }
        return new MultiSeriesActivity(points, totalSyncChanges, totalSyncRows, totalEtlChanges, totalEtlRows);
    }

    /**
     * The UTC hour boundary the query's calendar fields describe.
     *
     * <p>The session time zone is pinned to UTC in application.yml, so the stored wall clock is
     * UTC and no zone conversion belongs here.
     */
    private static Instant hourOf(Object[] row) {
        return LocalDateTime.of(
                        ((Number) row[0]).intValue(), ((Number) row[1]).intValue(),
                        ((Number) row[2]).intValue(), ((Number) row[3]).intValue(), 0)
                .toInstant(ZoneOffset.UTC);
    }

    /** One hour of the multi-series trend chart: sync and ETL values. */
    public record SeriesPoint(String label,
                               long syncChanges, long syncRows,
                               long etlChanges, long etlRows) {
    }

    /** The whole trend window plus totals for both real-time sync and ETL. */
    public record MultiSeriesActivity(List<SeriesPoint> points,
                                       long totalSyncChanges, long totalSyncRows,
                                       long totalEtlChanges, long totalEtlRows) {
    }

    /** Dashboard figures. */
    @Getter
    @Setter
    public static class Stats {
        private long projectCount;
        private long enabledProjectCount;
        private long etlTaskCount;
        private long enabledEtlTaskCount;
        private long databaseCount;
        private long syncedTableCount;
        private long changesToday;
        private long rowsToday;
        private long errorTaskCount;
        private List<ChangeLog> recentChanges = new ArrayList<>();
        private List<ProjectSummary> projectSummaries = new ArrayList<>();

        private void addActivity(ActivityTotals totals) {
            if (totals != null) {
                changesToday += totals.changes();
                rowsToday += totals.rows();
            }
        }
    }

    /** One project's row in the dashboard overview. */
    @Getter
    @Setter
    public static class ProjectSummary {
        private Project project;
        private SyncTask task;
        private int trackedTableCount;
        private long totalRowsSynced;

        /** Same rule as the list and detail badges (see the projects.html badge comment):
         *  the ERROR hat wins, otherwise the enabled flag is the live state. The raw task
         *  status reads RUNNING for a cleanly stopped CDC project. */
        public String statusName() {
            if (task != null && task.getStatus() == TaskStatus.ERROR) {
                return TaskStatus.ERROR.name();
            }
            if (project != null && Boolean.TRUE.equals(project.getEnabled())) {
                return TaskStatus.RUNNING.name();
            }
            return TaskStatus.STOPPED.name();
        }
    }
}
