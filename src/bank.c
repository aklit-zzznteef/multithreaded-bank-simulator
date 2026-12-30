#include "bank.h"
#include <limits.h>
#include <inttypes.h>
#include <pthread.h>
#include <string.h>
#include <time.h>
#include <errno.h>

static int thread_count;
static pthread_mutex_t global_mutex =
    PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t *account_mutexes = NULL;
static ssize_t initialized_mutexes = 0;

static int64_t *initial_balances = NULL;
static int64_t *parallel_balances = NULL;
static int64_t *parallel_statuses = NULL;
static double parallel_time = 0.0;
static double serial_time = 0.0;

struct worker_args {
    int thread_id;
    ssize_t start;
    ssize_t end;
    int failed;
};
static pthread_t *threads = NULL;
static struct worker_args *args = NULL;

static int initialize_account_mutexes(void)
{
    account_mutexes = calloc(balances_used_count,
                             sizeof(pthread_mutex_t));

    if (account_mutexes == NULL)
        return -1;

    for (ssize_t i = 0; i < balances_used_count; i++) {
        if (pthread_mutex_init(&account_mutexes[i], NULL) != 0)
            return -1;

        initialized_mutexes++;
    }

    return 0;
}

static int initialize_snapshots(void)
{
    initial_balances = calloc(balances_used_count,
                              sizeof(int64_t));

    parallel_balances = calloc(balances_used_count,
                               sizeof(int64_t));

    if (initial_balances == NULL ||
        parallel_balances == NULL)
        return -1;

    if (transactions_used_count > 0) {

        parallel_statuses = calloc(transactions_used_count,
                                   sizeof(int64_t));

        if (parallel_statuses == NULL)
            return -1;
    }

    memcpy(initial_balances,
           balances,
           balances_used_count * sizeof(int64_t));

    return 0;
}

static void save_parallel_results(void)
{
    memcpy(parallel_balances,
           balances,
           balances_used_count * sizeof(int64_t));

    for (ssize_t i = 0; i < transactions_used_count; i++) {
        parallel_statuses[i] = transactions[i].succeded;
    }
}

static void restore_initial_state(void)
{
    memcpy(balances,
           initial_balances,
           balances_used_count * sizeof(int64_t));

    for (ssize_t i = 0; i < transactions_used_count; i++) {
        transactions[i].succeded = 0;
    }

    pending_queue_used_count = 0;

    time_tick = 0;
}

static void free_memory(void)
{
    for (ssize_t i = 0; i < initialized_mutexes; i++)
        pthread_mutex_destroy(&account_mutexes[i]);

    free(account_mutexes);

    free(balances);
    free(transactions);
    free(checkpoints);
    free(pending_queue);
    free(timeline);
    free(initial_balances);
    free(parallel_balances);
    free(parallel_statuses);
    free(threads);
    free(args);
}

static int read_input(const char *filename)
{
    FILE *file = fopen(filename, "r");

    if (file == NULL) {
        perror("fopen");
        return -1;
    }

    /* Read account count */
    if (fscanf(file, "%zd", &balances_size) != 1 ||
        balances_size <= 0)
        goto error;

    balances = calloc(balances_size, sizeof(int64_t));

    if (balances == NULL)
        goto error;

    /* Read initial balances */
    for (ssize_t i = 0; i < balances_size; i++) {
        if (fscanf(file, "%" SCNd64, &balances[i]) != 1 ||
            balances[i] < 0)
            goto error;

        balances_used_count++;
    }

    /* Read transaction count */
    if (fscanf(file, "%zd", &transactions_size) != 1 ||
        transactions_size < 0)
        goto error;

    if (transactions_size > 0) {
        transactions = calloc(transactions_size,
                              sizeof(struct transaction));

        if (transactions == NULL)
            goto error;
    }

    /* Allocate checkpoint array */
    if (transactions_size == SSIZE_MAX)
        goto error;

    checkpoints_size = transactions_size + 1;

    checkpoints = calloc(checkpoints_size, sizeof(int64_t));

    if (checkpoints == NULL)
        goto error;

    /* Read transactions and checkpoints */
    while (transactions_used_count < transactions_size) {

        ssize_t src, dst;
        int64_t amount;

        int result = fscanf(file, "%zd", &src);

        if (result == 0) {
            char word[32];

            if (fscanf(file, "%31s", word) != 1 ||
                strcmp(word, "CHECKPOINT") != 0)
                goto error;

            if (checkpoints_used_count >= checkpoints_size - 1)
                goto error;

            checkpoints[checkpoints_used_count] =
                transactions_used_count;

            checkpoints_used_count++;
            continue;
        }

        if (result != 1)
            goto error;

        if (fscanf(file, "%zd %" SCNd64,
                   &dst, &amount) != 2)
            goto error;

        if (src < 0 || src >= balances_size ||
            dst < 0 || dst >= balances_size ||
            amount < 0)
            goto error;

        struct transaction *t =
            &transactions[transactions_used_count];

        t->ID = transactions_used_count;
        t->src = src;
        t->dst = dst;
        t->amount = amount;
        t->succeded = 0;

        transactions_used_count++;
    }

    /* Add the implicit final checkpoint */
    checkpoints[checkpoints_used_count] =
        transactions_used_count;

    checkpoints_used_count++;

    /* Read hourly rate */
    if (fscanf(file, "%" SCNd64, &rate) != 1 || rate < 0)
        goto error;

    fclose(file);
    return 0;

error:
    fclose(file);
    return -1;
}

static int initialize_pending_queue(void)
{
    pending_queue_size = transactions_size;
    pending_queue_used_count = 0;

    if (pending_queue_size == 0)
        return 0;

    pending_queue = calloc(pending_queue_size,
                           sizeof(struct transaction *));

    if (pending_queue == NULL)
        return -1;

    return 0;
}

static void pack_value(uint8_t *bytes, int offset,
                       uint64_t value)
{
    for (int i = 0; i < 8; i++) {
        bytes[offset + i] = (value >> (8 * i)) & 0xFF;
    }
}

static void pack_signature_input(
    signature_calculator_input_t *input,
    const struct transaction *t,
    int64_t timestamp)
{
    pack_value(input->bytes, 0, t->ID);
    pack_value(input->bytes, 8, timestamp);
    pack_value(input->bytes, 16, t->amount);
    pack_value(input->bytes, 24, t->dst);
    pack_value(input->bytes, 32, t->src);
}

int signature_calculator(
    signature_calculator_output_t *hash_calculated,
    signature_calculator_input_t *hashed)
{
    uint8_t masked[40];

    /* Apply input mask */
    for (int i = 0; i < 40; i++) {
        masked[i] = hashed->bytes[i] ^
                    signature_mask_input[i];
    }

    /* Initialize output */
    memset(hash_calculated->bytes, 0,
           sizeof(hash_calculated->bytes));

    int output_bit = 0;

    /* Remove specified bits */
    for (int i = 0; i < 320; i++) {

        if (i % 5 == 3)
            continue;

        int byte_index = i / 8;
        int bit_index = i % 8;

        uint8_t bit =
            (masked[byte_index] >> bit_index) & 1;

        hash_calculated->bytes[output_bit / 8] |=
            bit << (output_bit % 8);

        output_bit++;
    }

    /* Apply output mask */
    for (int i = 0; i < 32; i++) {
        hash_calculated->bytes[i] ^=
            signature_mask_output[i];
    }

    return 0;
}

static int ensure_timeline_capacity(ssize_t required)
{
    if (required <= timeline_size)
        return 0;

    ssize_t new_size = timeline_size == 0 ? 64 : timeline_size;

    while (new_size < required) {
        if (new_size > SSIZE_MAX / 2)
            return -1;

        new_size *= 2;
    }

    if ((size_t)new_size > SIZE_MAX / sizeof(*timeline))
        return -1;

    struct timeline_entry *new_timeline =
        realloc(timeline, new_size * sizeof(*timeline));

    if (new_timeline == NULL)
        return -1;

    timeline = new_timeline;
    timeline_size = new_size;

    return 0;
}

static int reserve_timeline_entry(void)
{
    if (timeline_used_count == SSIZE_MAX)
        return -1;

    return ensure_timeline_capacity(timeline_used_count + 1);
}

static struct timeline_entry *claim_entry(
    enum timeline_entry_types type,
    struct transaction *t,
    int successful)
{
    struct timeline_entry *entry =
        &timeline[timeline_used_count++];

    entry->done = t;
    entry->type = type;
    entry->is_successful = successful;
    entry->timestamp = time_tick++;

    if (type != TRANSACTIONS || !successful)
        memset(&entry->signature, 0,
               sizeof(entry->signature));

    return entry;
}

static void finish_entry(struct timeline_entry *entry)
{
    if (entry->type == TRANSACTIONS &&
        entry->is_successful) {

        signature_calculator_input_t input;
        signature_calculator_output_t output;

        pack_signature_input(&input,
                             entry->done,
                             entry->timestamp);

        signature_calculator(&output, &input);

        entry->signature = output;
    }

    checker();
    logger(entry);
}

static void record_entry(enum timeline_entry_types type,
                         struct transaction *t,
                         int successful)
{
    struct timeline_entry *entry =
        claim_entry(type, t, successful);

    finish_entry(entry);
}

static int execute_transaction(struct transaction *t)
{
    if (balances[t->src] < t->amount)
        return 0;

    /* A self-transfer restores the same balance after the debit. */
    if (t->src != t->dst && balances[t->dst] > INT64_MAX - t->amount) {
        fprintf(stderr, "Balance overflow in transaction %" PRId64 "\n", t->ID);
        return -1;
    }

    balances[t->src] -= t->amount;
    balances[t->dst] += t->amount;

    t->succeded = 1;

    return 1;
}

static int add_to_pending(struct transaction *t)
{
    if (pending_queue_used_count >= pending_queue_size)
        return -1;

    pending_queue[pending_queue_used_count] = t;
    pending_queue_used_count++;

    return 0;
}

static int attempt_transaction(struct transaction *t,
                               ssize_t pending_index)
{
    if (reserve_timeline_entry() != 0)
        return -1;

    int successful = execute_transaction(t);
    if (successful < 0)
        return -1;

    if (!successful && pending_index == -1) {

        if (add_to_pending(t) != 0)
            return -1;

    } else if (successful && pending_index >= 0) {

        memmove(&pending_queue[pending_index],
                &pending_queue[pending_index + 1],
                (pending_queue_used_count - pending_index - 1)
                * sizeof(*pending_queue));

        pending_queue_used_count--;
    }

    record_entry(TRANSACTIONS, t, successful);

    return successful;
}

static int process_pending(void)
{
    int progress;

    do {
        progress = 0;
        ssize_t i = 0;

        while (i < pending_queue_used_count) {

            struct transaction *t = pending_queue[i];

            int result = attempt_transaction(t, i);

            if (result == -1)
                return -1;

            if (result == 1) {
                progress = 1;
            } else {
                i++;
            }
        }

    } while (progress);

    return 0;
}

static int apply_rate(void)
{
    /* Validate the entire checkpoint before crediting any account. */
    for (ssize_t i = 0; i < balances_used_count; i++) {
        if (balances[i] > INT64_MAX - rate) {
            fprintf(stderr, "Rate overflow at account %zd\n", i);
            return -1;
        }
    }

    for (ssize_t i = 0; i < balances_used_count; i++)
        balances[i] += rate;

    return 0;
}

static int process_checkpoint(int is_last)
{
    if (process_pending() != 0)
        return -1;

    if (reserve_timeline_entry() != 0)
        return -1;

    if (is_last) {

        for (ssize_t i = 0; i < pending_queue_used_count; i++) {
            pending_queue[i]->succeded = -1;
        }

        record_entry(END, NULL, 0);

    } else {

        if (apply_rate() != 0)
            return -1;

        record_entry(CHECKPOINTS, NULL, 1);
    }

    return 0;
}

static int attempt_parallel_transaction(struct transaction *t)
{
    int successful = execute_transaction(t);
    if (successful < 0)
        return -1;

    pthread_mutex_lock(&global_mutex);

    if (!successful) {
        if (add_to_pending(t) != 0) {
            pthread_mutex_unlock(&global_mutex);
            return -1;
        }
    }

    struct timeline_entry *entry =
        claim_entry(TRANSACTIONS, t, successful);

    pthread_mutex_unlock(&global_mutex);

    finish_entry(entry);

    return successful;
}

static void *worker(void *arg)
{
    struct worker_args *args = arg;

    const ssize_t start = args->start + args->thread_id;
    const ssize_t end = args->end;
    const ssize_t step = thread_count;

    for (ssize_t i = start; i < end; i += step) {

        struct transaction *t = &transactions[i];

        /* Acquire in ascending account order, including for reverse transfers. */
        ssize_t first = t->src < t->dst ? t->src : t->dst;
        ssize_t second = t->src < t->dst ? t->dst : t->src;
        pthread_mutex_lock(&account_mutexes[first]);
        if (first != second)
            pthread_mutex_lock(&account_mutexes[second]);

        int result = attempt_parallel_transaction(t);

        if (first != second)
            pthread_mutex_unlock(&account_mutexes[second]);
        pthread_mutex_unlock(&account_mutexes[first]);

        if (result == -1) {
            args->failed = 1;
            return NULL;
        }
    }

    return NULL;
}

int parallel_application(void)
{
    ssize_t start = 0;

    for (ssize_t c = 0; c < checkpoints_used_count; c++) {

        ssize_t end = checkpoints[c];

        int created = 0;
        int failed = 0;

        ssize_t segment_size = end - start;

        if (segment_size > SSIZE_MAX - timeline_used_count ||
            ensure_timeline_capacity(
                timeline_used_count + segment_size) != 0)
            return -1;

        /* Create worker threads */
        for (int i = 0; i < thread_count; i++) {

            args[i].thread_id = i;
            args[i].start = start;
            args[i].end = end;
            args[i].failed = 0;

            if (pthread_create(&threads[i],
                               NULL,
                               worker,
                               &args[i]) != 0) {

                failed = 1;
                break;
            }

            created++;
        }

        /* Wait for all workers */
        for (int i = 0; i < created; i++) {

            if (pthread_join(threads[i], NULL) != 0) {
                fprintf(stderr, "Thread join failed.\n");
                exit(EXIT_FAILURE);
            }

            if (args[i].failed)
                failed = 1;
        }

        if (failed)
            return -1;

        /* Process checkpoint */
        int is_last = (c == checkpoints_used_count - 1);

        if (process_checkpoint(is_last) != 0)
            return -1;

        start = end;
    }

    return 0;
}

static int compare_timestamps(const void *a, const void *b)
{
    const struct timeline_entry *first = a;
    const struct timeline_entry *second = b;

    if (first->timestamp < second->timestamp)
        return -1;

    if (first->timestamp > second->timestamp)
        return 1;

    return 0;
}

int serial_application(void)
{
    ssize_t entry_count = timeline_used_count;

    /* Sort the parallel timeline by timestamp */
    qsort(timeline,
          entry_count,
          sizeof(struct timeline_entry),
          compare_timestamps);

    /* Replay follows the same left-to-right passes as process_pending(). */
    ssize_t next_retry = 0;

    /* Rebuild the timeline during replay */
    timeline_used_count = 0;

    for (ssize_t i = 0; i < entry_count; i++) {

        struct timeline_entry expected = timeline[i];

        if (expected.timestamp != time_tick) {
            fprintf(stderr, "Timestamp mismatch.\n");
            return -1;
        }

        switch (expected.type) {

        case TRANSACTIONS: {

            struct transaction *t = expected.done;

            if (t == NULL)
                return -1;

            /* A first attempt cannot already be in the pending queue. */
            int retry = next_retry < pending_queue_used_count &&
                        pending_queue[next_retry] == t;
            int result = attempt_transaction(t, retry ? next_retry : -1);
            if (result < 0)
                return -1;

            /* Successful removal shifts the next entry into the same slot. */
            if (retry && !result)
                next_retry++;
            if (next_retry == pending_queue_used_count)
                next_retry = 0;

            if (result != expected.is_successful) {
                fprintf(stderr,
                        "Outcome mismatch at timestamp %" PRId64 "\n",
                        expected.timestamp);
                return -1;
            }

            if (result == 1 &&
                memcmp(timeline[i].signature.bytes,
                       expected.signature.bytes,
                       sizeof(expected.signature.bytes)) != 0) {

                fprintf(stderr, "Signature mismatch.\n");
                return -1;
            }

            break;
        }

        case CHECKPOINTS:

            if (apply_rate() != 0)
                return -1;

            record_entry(CHECKPOINTS, NULL, 1);

            break;

        case END:

            if (i != entry_count - 1)
                return -1;

            for (ssize_t j = 0;
                 j < pending_queue_used_count;
                 j++) {

                pending_queue[j]->succeded = -1;
            }

            record_entry(END, NULL, 0);

            break;

        default:
            return -1;
        }
    }

    if (entry_count == 0 ||
        timeline[entry_count - 1].type != END ||
        timeline_used_count != entry_count ||
        time_tick != entry_count)
        return -1;

    return 0;
}

static int compare_results(void)
{
    /* Compare final account balances */
    for (ssize_t i = 0; i < balances_used_count; i++) {

        if (parallel_balances[i] != balances[i]) {

            fprintf(stderr,
                    "Balance mismatch at account %zd\n", i);

            return -1;
        }
    }

    /* Compare final transaction statuses */
    for (ssize_t i = 0; i < transactions_used_count; i++) {

        if (parallel_statuses[i] !=
            transactions[i].succeded) {

            fprintf(stderr,
                    "Status mismatch at transaction %zd\n", i);

            return -1;
        }
    }

    return 0;
}

static double elapsed_time(struct timespec start,
                           struct timespec end)
{
    double seconds = end.tv_sec - start.tv_sec;

    double nanoseconds =
        end.tv_nsec - start.tv_nsec;

    return seconds + nanoseconds / 1000000000.0;
}

int speedup(void)
{
    if (parallel_time <= 0.0)
        return -1;

    speedup_value = serial_time / parallel_time;

    return 0;
}

static int initialize_worker_memory(void)
{
    threads = calloc(thread_count, sizeof(*threads));

    args = calloc(thread_count, sizeof(*args));

    if (threads == NULL || args == NULL)
        return -1;

    return 0;
}

static int initialize_timeline(void)
{
    if (transactions_used_count >
        SSIZE_MAX - checkpoints_used_count)
        return -1;

    ssize_t required =
        transactions_used_count + checkpoints_used_count;

    return ensure_timeline_capacity(required);
}

static void print_run(const char *prefix, const int64_t *values,
                      const int64_t *saved_statuses)
{
    printf("%s_BALANCES", prefix);
    for (ssize_t i = 0; i < balances_used_count; i++)
        printf(" %" PRId64, values[i]);

    printf("\n%s_ABORTED", prefix);
    for (ssize_t i = 0; i < transactions_used_count; i++) {
        int64_t status = saved_statuses ? saved_statuses[i] : transactions[i].succeded;
        if (status == -1)
            printf(" %zd", i);
    }
    printf("\n");
}

static void print_results(void)
{
    print_run("PAR", parallel_balances, parallel_statuses);
    print_run("SEQ", balances, NULL);

    /* Execution times and speedup */
    printf("T_par %.6f\n", parallel_time);
    printf("T_seq %.6f\n", serial_time);
    printf("S %.6f\n", speedup_value);
}

int main(int argc, char *argv[])
{
    if (argc != 3) {
        fprintf(stderr,
                "Usage: %s <input_file> <thread_count>\n",
                argv[0]);
        return 1;
    }

    /* Parse thread count */
    char *endptr;

    errno = 0;

    long requested_threads = strtol(argv[2], &endptr, 10);

    if (errno != 0 || endptr == argv[2] ||
        *endptr != '\0' || requested_threads <= 0 ||
        requested_threads > INT_MAX) {

        fprintf(stderr, "Invalid thread count.\n");
        return 1;
    }

    thread_count = (int)requested_threads;

    /* Read input and initialize data structures */
    if (read_input(argv[1]) != 0) {
        fprintf(stderr, "Failed to read input.\n");
        goto error;
    }

    if (initialize_pending_queue() != 0 ||
        initialize_account_mutexes() != 0 ||
        initialize_snapshots() != 0 ||
        initialize_worker_memory() != 0 ||
        initialize_timeline() != 0) {

        fprintf(stderr, "Initialization failed.\n");
        goto error;
    }

    struct timespec start, end;

    /* Parallel execution */
    if (clock_gettime(CLOCK_MONOTONIC, &start) != 0)
        goto clock_error;

    if (parallel_application() != 0) {
        fprintf(stderr, "Parallel execution failed.\n");
        goto error;
    }

    if (clock_gettime(CLOCK_MONOTONIC, &end) != 0)
        goto clock_error;

    parallel_time = elapsed_time(start, end);

    /* Preserve results and restore initial conditions */
    save_parallel_results();
    restore_initial_state();

    /* Serial execution */
    if (clock_gettime(CLOCK_MONOTONIC, &start) != 0)
        goto clock_error;

    if (serial_application() != 0) {
        fprintf(stderr, "Serial replay failed.\n");
        goto error;
    }

    if (clock_gettime(CLOCK_MONOTONIC, &end) != 0)
        goto clock_error;

    serial_time = elapsed_time(start, end);

    /* Verify results */
    if (compare_results() != 0) {
        fprintf(stderr, "Result comparison failed.\n");
        goto error;
    }

    /* Calculate speedup */
    if (speedup() != 0) {
        fprintf(stderr, "Speedup calculation failed.\n");
        goto error;
    }

    /* Required output */
    print_results();

    free_memory();
    return 0;

clock_error:
    perror("clock_gettime");

error:
    free_memory();
    return 1;
}
