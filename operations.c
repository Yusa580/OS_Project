/*
 * operations.c - Part 2: Multi-threaded File Analytics
 *
 * Usage: ./operations -t <num_threads> -f <file>
 *
 * Reads reassembled.dat as an array of int32_t and computes:
 *   - MIN   (data parallelism: T worker threads each scan a contiguous
 *            block, mutex-protected reduction into a global minimum)
 *   - MAX   (data parallelism: identical structure to MIN)
 *   - SORT  (task + data parallelism: parallel merge sort)
 *
 * Task parallelism: the min task, max task, and sort task are each run on
 * their own thread and execute CONCURRENTLY with one another (three
 * independent "tasks" in flight at once), then joined.
 *
 * Sort task parallelism/data parallelism breakdown:
 *   1. DATA parallelism: the array is split into T contiguous chunks.
 *   2. TASK parallelism: each chunk is sorted by an independently running
 *      thread ("subarray sort tasks"). A mutex + condition variable pair
 *      is used to let the sort-coordinator thread know once all T sort
 *      tasks have completed (pthread_cond_wait/broadcast).
 *   3. The sorted chunks are then merged bottom-up, level by level. Each
 *      pairwise merge at a given level runs as its own thread (more task
 *      parallelism); a semaphore bounds how many merge threads may be
 *      actively merging at once, to avoid oversubscribing the CPU.
 *
 * Synchronization primitives used (matches mandatory table, section 2):
 *   pthread_mutex_t  -> protects global min/max accumulators
 *   sem_t            -> limits concurrently active merge-phase threads
 *   pthread_cond_t   -> signals the sort task once all chunk-sorts finish
 */

#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <getopt.h>
#include <errno.h>
#include <time.h>
#include <pthread.h>
#include <semaphore.h>

/* ---------- Globals shared across worker threads ---------- */

static int32_t *g_arr = NULL;
static long g_n = 0;
static int g_T = 4; /* thread count from -t */

/* --- Min/Max reduction (DATA PARALLELISM) --- */
static pthread_mutex_t g_minmax_mutex = PTHREAD_MUTEX_INITIALIZER;
static int32_t g_global_min = INT32_MAX;
static int32_t g_global_max = INT32_MIN;

/* --- Sort coordination (TASK + DATA PARALLELISM) --- */
static pthread_mutex_t g_sort_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_sort_cond = PTHREAD_COND_INITIALIZER;
static int g_sort_chunks_done = 0;
static sem_t g_merge_sem; /* bounds concurrently active merge threads */

/* ============================================================
 * DATA PARALLELISM: min / max
 * ============================================================ */

typedef struct {
    long start, end; /* [start, end) range this thread owns */
} range_t;

/* ---- MIN ---- */
static void *worker_min(void *arg) {
    range_t *r = (range_t *)arg;
    int32_t local_min = INT32_MAX;
    for (long i = r->start; i < r->end; i++) {
        if (g_arr[i] < local_min) local_min = g_arr[i];
    }
    pthread_mutex_lock(&g_minmax_mutex);
    if (local_min < g_global_min) g_global_min = local_min;
    pthread_mutex_unlock(&g_minmax_mutex);
    free(r);
    return NULL;
}

/* ---- MAX ---- */
static void *worker_max(void *arg) {
    range_t *r = (range_t *)arg;
    int32_t local_max = INT32_MIN;
    for (long i = r->start; i < r->end; i++) {
        if (g_arr[i] > local_max) local_max = g_arr[i];
    }
    pthread_mutex_lock(&g_minmax_mutex);
    if (local_max > g_global_max) g_global_max = local_max;
    pthread_mutex_unlock(&g_minmax_mutex);
    free(r);
    return NULL;
}

/* Splits [0, g_n) into up to g_T contiguous blocks and spawns one worker
 * thread per block (DATA PARALLELISM). */
static void run_data_parallel_reduction(void *(*worker)(void *)) {
    if (g_n == 0) return;
    int T = g_T;
    long chunk = (g_n + T - 1) / T;
    pthread_t *threads = malloc(sizeof(pthread_t) * (size_t)T);
    int spawned = 0;

    for (int t = 0; t < T; t++) {
        long start = (long)t * chunk;
        long end = start + chunk;
        if (end > g_n) end = g_n;
        if (start >= end) break;

        range_t *r = malloc(sizeof(range_t));
        r->start = start;
        r->end = end;
        pthread_create(&threads[spawned], NULL, worker, r);
        spawned++;
    }
    for (int i = 0; i < spawned; i++) pthread_join(threads[i], NULL);
    free(threads);
}

/* TASK: the "min" task, run concurrently with "max" and "sort" tasks. */
static void *task_min(void *arg) {
    (void)arg;
    run_data_parallel_reduction(worker_min);
    return NULL;
}

/* TASK: the "max" task, run concurrently with "min" and "sort" tasks. */
static void *task_max(void *arg) {
    (void)arg;
    run_data_parallel_reduction(worker_max);
    return NULL;
}

/* ============================================================
 * TASK + DATA PARALLELISM: parallel merge sort
 * ============================================================ */

static int cmp_int32(const void *a, const void *b) {
    int32_t x = *(const int32_t *)a;
    int32_t y = *(const int32_t *)b;
    return (x > y) - (x < y);
}

typedef struct {
    long start, end; /* [start, end) chunk to sort in place with qsort */
} sort_chunk_t;

/* TASK: an independent "subarray sort" task. Several of these run
 * concurrently (one per chunk), which is the TASK-parallel half of the
 * sort; each operates over its own contiguous slice, which is the
 * DATA-parallel half. */
static void *worker_sort_chunk(void *arg) {
    sort_chunk_t *c = (sort_chunk_t *)arg;
    qsort(g_arr + c->start, (size_t)(c->end - c->start), sizeof(int32_t), cmp_int32);

    pthread_mutex_lock(&g_sort_mutex);
    g_sort_chunks_done++;
    pthread_cond_broadcast(&g_sort_cond); /* wake the coordinator every time; it re-checks the count */
    pthread_mutex_unlock(&g_sort_mutex);

    free(c);
    return NULL;
}

/* Standard in-place merge of two adjacent sorted runs [start,mid) and
 * [mid,end) using a temporary buffer. */
static void merge_ranges(int32_t *arr, long start, long mid, long end) {
    long left_len = mid - start;
    long right_len = end - mid;
    int32_t *tmp = malloc((size_t)(left_len + right_len) * sizeof(int32_t));

    long i = start, j = mid, k = 0;
    while (i < mid && j < end) {
        tmp[k++] = (arr[i] <= arr[j]) ? arr[i++] : arr[j++];
    }
    while (i < mid) tmp[k++] = arr[i++];
    while (j < end) tmp[k++] = arr[j++];

    memcpy(arr + start, tmp, (size_t)(left_len + right_len) * sizeof(int32_t));
    free(tmp);
}

typedef struct {
    long start, mid, end;
} merge_job_t;

/* TASK: one pairwise merge at a given bottom-up level. Several of these
 * run concurrently per level (task parallelism); a semaphore bounds how
 * many are allowed to be simultaneously active. */
static void *worker_merge(void *arg) {
    merge_job_t *j = (merge_job_t *)arg;
    sem_wait(&g_merge_sem);
    merge_ranges(g_arr, j->start, j->mid, j->end);
    sem_post(&g_merge_sem);
    free(j);
    return NULL;
}

/* TASK: the top-level "sort" task, run concurrently with "min" and "max". */
static void *task_sort(void *arg) {
    (void)arg;
    if (g_n <= 1) return NULL;

    int T = g_T;
    long chunk = (g_n + T - 1) / T;

    /* boundaries[i] = start offset of chunk i; boundaries[num_chunks] = g_n */
    long *boundaries = malloc(sizeof(long) * (size_t)(T + 1));
    int num_chunks = 0;

    pthread_t *sort_threads = malloc(sizeof(pthread_t) * (size_t)T);

    for (int t = 0; t < T; t++) {
        long start = (long)t * chunk;
        long end = start + chunk;
        if (end > g_n) end = g_n;
        if (start >= end) break;

        boundaries[num_chunks] = start;
        sort_chunk_t *c = malloc(sizeof(sort_chunk_t));
        c->start = start;
        c->end = end;
        pthread_create(&sort_threads[num_chunks], NULL, worker_sort_chunk, c);
        num_chunks++;
    }
    boundaries[num_chunks] = g_n;

    /* --- CONDITION VARIABLE: wait for all independent sort tasks --- */
    pthread_mutex_lock(&g_sort_mutex);
    while (g_sort_chunks_done < num_chunks) {
        pthread_cond_wait(&g_sort_cond, &g_sort_mutex);
    }
    pthread_mutex_unlock(&g_sort_mutex);

    for (int i = 0; i < num_chunks; i++) pthread_join(sort_threads[i], NULL);
    free(sort_threads);

    /* --- Bottom-up pairwise merge levels (TASK parallelism per level) --- */
    int n_runs = num_chunks;
    while (n_runs > 1) {
        int next_n_runs = (n_runs + 1) / 2;
        long *next_boundaries = malloc(sizeof(long) * (size_t)(next_n_runs + 1));
        pthread_t *merge_threads = malloc(sizeof(pthread_t) * (size_t)next_n_runs);
        int spawned = 0;

        for (int i = 0; i < next_n_runs; i++) {
            int left = 2 * i, right = 2 * i + 1;
            next_boundaries[i] = boundaries[left];
            if (right < n_runs) {
                merge_job_t *j = malloc(sizeof(merge_job_t));
                j->start = boundaries[left];
                j->mid = boundaries[right];
                j->end = boundaries[right + 1];
                pthread_create(&merge_threads[spawned], NULL, worker_merge, j);
                spawned++;
            }
            /* If there's no right-hand partner (odd run count), that run
             * simply carries forward unmerged to the next level. */
        }
        next_boundaries[next_n_runs] = boundaries[n_runs];

        for (int i = 0; i < spawned; i++) pthread_join(merge_threads[i], NULL);
        free(merge_threads);

        free(boundaries);
        boundaries = next_boundaries;
        n_runs = next_n_runs;
    }

    free(boundaries);
    return NULL;
}

/* ============================================================
 * File I/O + main
 * ============================================================ */

static int32_t *read_int32_file(const char *path, long *out_n) {
    FILE *f = fopen(path, "rb");
    if (!f) { perror("fopen input"); return NULL; }

    if (fseek(f, 0, SEEK_END) != 0) { perror("fseek"); fclose(f); return NULL; }
    long size_bytes = ftell(f);
    if (size_bytes < 0) { perror("ftell"); fclose(f); return NULL; }
    rewind(f);

    long n = size_bytes / (long)sizeof(int32_t);
    int32_t *arr = malloc((size_t)n * sizeof(int32_t));
    if (!arr) { fprintf(stderr, "malloc failed for %ld ints\n", n); fclose(f); return NULL; }

    size_t read_count = fread(arr, sizeof(int32_t), (size_t)n, f);
    fclose(f);

    if ((long)read_count != n) {
        fprintf(stderr, "Short read: expected %ld ints, got %zu\n", n, read_count);
        free(arr);
        return NULL;
    }

    *out_n = n;
    return arr;
}

static int write_result_files(void) {
    FILE *fmin = fopen("result_min.txt", "w");
    if (!fmin) { perror("fopen result_min.txt"); return -1; }
    fprintf(fmin, "MIN=%d\n", g_global_min);
    fclose(fmin);

    FILE *fmax = fopen("result_max.txt", "w");
    if (!fmax) { perror("fopen result_max.txt"); return -1; }
    fprintf(fmax, "MAX=%d\n", g_global_max);
    fclose(fmax);

    FILE *fsorted = fopen("result_sorted.dat", "wb");
    if (!fsorted) { perror("fopen result_sorted.dat"); return -1; }
    size_t written = fwrite(g_arr, sizeof(int32_t), (size_t)g_n, fsorted);
    fclose(fsorted);
    if ((long)written != g_n) {
        fprintf(stderr, "Short write to result_sorted.dat\n");
        return -1;
    }

    return 0;
}

static void append_part2_log(long elapsed_ms) {
    FILE *f = fopen("execution_log.txt", "a");
    if (!f) { perror("fopen execution_log.txt"); return; }
    fprintf(f, "[PART2] THREADS=%d | DATA_PARALLEL=min,max | TASK_PARALLEL=sort\n", g_T);
    fprintf(f, "[PART2] TIME_MS=%ld | SORT_ALGO=parallel_merge_sort\n", elapsed_ms);
    fprintf(f, "[STATUS] SUCCESS\n");
    fclose(f);
}

static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

int main(int argc, char *argv[]) {
    int opt;
    char *filename = NULL;

    while ((opt = getopt(argc, argv, "t:f:")) != -1) {
        switch (opt) {
            case 't': g_T = atoi(optarg); break;
            case 'f': filename = optarg; break;
            default:
                fprintf(stderr, "Usage: %s -t <num_threads> -f <file>\n", argv[0]);
                exit(EXIT_FAILURE);
        }
    }

    if (g_T <= 0 || filename == NULL) {
        fprintf(stderr, "Usage: %s -t <num_threads> -f <file>\n", argv[0]);
        exit(EXIT_FAILURE);
    }

    long start_ms = now_ms();

    g_arr = read_int32_file(filename, &g_n);
    if (g_arr == NULL) {
        fprintf(stderr, "[Operations] Failed to read '%s'\n", filename);
        exit(EXIT_FAILURE);
    }
    printf("[Operations] Loaded %ld int32 values from '%s' using %d threads.\n",
           g_n, filename, g_T);

    if (sem_init(&g_merge_sem, 0, (unsigned int)(g_T > 0 ? g_T : 1)) != 0) {
        perror("sem_init");
        exit(EXIT_FAILURE);
    }

    /* --- TASK PARALLELISM: run min, max, and sort concurrently --- */
    pthread_t th_min, th_max, th_sort;
    pthread_create(&th_min, NULL, task_min, NULL);
    pthread_create(&th_max, NULL, task_max, NULL);
    pthread_create(&th_sort, NULL, task_sort, NULL);

    pthread_join(th_min, NULL);
    pthread_join(th_max, NULL);
    pthread_join(th_sort, NULL);

    sem_destroy(&g_merge_sem);

    long elapsed_ms = now_ms() - start_ms;

    if (g_n == 0) {
        g_global_min = 0;
        g_global_max = 0;
    }

    printf("[Operations] MIN=%d MAX=%d (computed in %ld ms)\n",
           g_global_min, g_global_max, elapsed_ms);

    if (write_result_files() != 0) {
        free(g_arr);
        exit(EXIT_FAILURE);
    }

    append_part2_log(elapsed_ms);

    free(g_arr);
    return 0;
}
