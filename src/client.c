#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <semaphore.h>
#include <pthread.h>
#include <stdint.h>

#define PORT 9090
#define SERVER_IP "127.0.0.1"

// FIXED buffer size (2GB) - This is the only "fixed" part now.
#define MAX_FILE_SIZE (2UL * 1024 * 1024 * 1024)

// Shared memory structure
typedef struct {
    char *buffer;
    size_t file_size;      // Inferred from chunk 1
    int total_chunks;
    int chunks_received;
    sem_t sem_received;
    pthread_mutex_t mutex;
} shared_data_t;

shared_data_t *shared = NULL;

// Function prototypes
void handle_client(int chunk_id, int total_chunks);
void write_reassembled_file(const char *filename);
void launch_operations(const char *file, int threads);

int main(int argc, char *argv[]) {
    int num_processes = 0;
    int opt;

    while ((opt = getopt(argc, argv, "p:")) != -1) {
        if (opt == 'p') num_processes = atoi(optarg);
    }

    if (num_processes <= 0) {
        fprintf(stderr, "Usage: %s -p <N>\n", argv[0]);
        exit(EXIT_FAILURE);
    }

    printf("[Main] Starting with %d children.\n", num_processes);

    // Create shared memory
    int shm_fd = shm_open("/reassembly", O_CREAT | O_RDWR, 0666);
    if (shm_fd == -1) { perror("shm_open"); exit(EXIT_FAILURE); }

    // FIXED SIZE: We always allocate MAX_FILE_SIZE (2GB)
    if (ftruncate(shm_fd, sizeof(shared_data_t) + MAX_FILE_SIZE) == -1) {
        perror("ftruncate");
        close(shm_fd);
        exit(EXIT_FAILURE);
    }

    shared = mmap(NULL, sizeof(shared_data_t) + MAX_FILE_SIZE,
                  PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (shared == MAP_FAILED) { perror("mmap"); exit(EXIT_FAILURE); }

    // Init shared data
    shared->buffer = (char *)shared + sizeof(shared_data_t);
    shared->total_chunks = num_processes;
    shared->chunks_received = 0;
    shared->file_size = 0; // Will be set by chunk 1

    sem_init(&shared->sem_received, 1, 0);
    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
    pthread_mutex_init(&shared->mutex, &attr);

    // Fork children
    for (int i = 1; i <= num_processes; i++) {
        pid_t pid = fork();
        if (pid == 0) {
            handle_client(i, num_processes);
            exit(0);
        } else if (pid < 0) {
            perror("fork");
            exit(EXIT_FAILURE);
        }
    }

    // Wait for all children
    for (int i = 0; i < num_processes; i++) wait(NULL);

    // Wait for all chunks (semaphore count == N)
    for (int i = 0; i < num_processes; i++) sem_wait(&shared->sem_received);

    printf("[Main] All chunks received. Total size: %ld bytes.\n", shared->file_size);

    // Write file
    write_reassembled_file("reassembled.dat");

    // Cleanup
    sem_destroy(&shared->sem_received);
    pthread_mutex_destroy(&shared->mutex);
    munmap(shared, sizeof(shared_data_t) + MAX_FILE_SIZE);
    close(shm_fd);
    shm_unlink("/reassembly");

    // Launch Part 2
    launch_operations("reassembled.dat", 4);

    return 0;
}

void handle_client(int chunk_id, int total_chunks) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) { perror("socket"); exit(EXIT_FAILURE); }

    struct sockaddr_in serv_addr = {0};
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(PORT);
    inet_pton(AF_INET, SERVER_IP, &serv_addr.sin_addr);

    if (connect(sock, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
        perror("connect");
        close(sock);
        exit(EXIT_FAILURE);
    }

    // Send request
    uint32_t net_id = htonl(chunk_id);
    uint32_t net_total = htonl(total_chunks);
    send(sock, &net_id, sizeof(net_id), 0);
    send(sock, &net_total, sizeof(net_total), 0);

    // Receive header
    uint32_t net_seq, net_size;
    recv(sock, &net_seq, sizeof(net_seq), 0);
    recv(sock, &net_size, sizeof(net_size), 0);

    uint32_t seq = ntohl(net_seq);
    uint32_t payload_size = ntohl(net_size);

    if (seq != chunk_id) {
        fprintf(stderr, "[Child %d] Wrong chunk! Expected %d, got %u\n",
                chunk_id, chunk_id, seq);
        close(sock);
        exit(EXIT_FAILURE);
    }

    // Receive payload
    char *payload = malloc(payload_size);
    size_t received = 0;
    while (received < payload_size) {
        ssize_t r = recv(sock, payload + received, payload_size - received, 0);
        if (r <= 0) break;
        received += r;
    }

    // CRITICAL: Infer total file size from chunk 1
    pthread_mutex_lock(&shared->mutex);
    if (shared->file_size == 0 && chunk_id == 1) {
        shared->file_size = payload_size * total_chunks;
        printf("[Child %d] Inferred total file size: %ld bytes\n",
               chunk_id, shared->file_size);
    }

    // Calculate offset using the inferred file size
    long chunk_size = shared->file_size / total_chunks;
    long offset = (chunk_id - 1) * chunk_size;

    // Write to shared buffer
    memcpy(shared->buffer + offset, payload, payload_size);
    shared->chunks_received++;
    pthread_mutex_unlock(&shared->mutex);

    // Signal completion
    sem_post(&shared->sem_received);

    free(payload);
    close(sock);
    printf("[Child %d] Done.\n", chunk_id);
}

void write_reassembled_file(const char *filename) {
    FILE *f = fopen(filename, "wb");
    fwrite(shared->buffer, 1, shared->file_size, f);
    fclose(f);
    printf("[Main] Written %s (%ld bytes).\n", filename, shared->file_size);
}

void launch_operations(const char *file, int threads) {
    pid_t pid = fork();
    if (pid == 0) {
        char t[16];
        snprintf(t, sizeof(t), "%d", threads);
        execlp("./operations", "operations", "-t", t, "-f", file, NULL);
        perror("execlp");
        exit(EXIT_FAILURE);
    }
    wait(NULL);
}