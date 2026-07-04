#include <stdio.h>  
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

#define PORT 9090

int main(int argc,char *argv[]) {


    if(argc !=2){
        fprintf(stderr,"Using: %s <input_file>\n", argv[0]);
        exit(EXIT_FAILURE);
    }

    int server_fd, client_socket;
    struct sockaddr_in address;
    int addrlen = sizeof(address);

    // creation of socket (IPv4, TPC)
    if ((server_fd = socket(AF_INET, SOCK_STREAM, 0)) == 0) {
        perror("Socket fehlgeschlagen");
        exit(EXIT_FAILURE);
    }

    //adress and port
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(PORT);

    
    if (bind(server_fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        perror("Bind fehlgeschlagen");
        exit(EXIT_FAILURE);
    }

    
    if (listen(server_fd, 10) < 0) {
        perror("Listen fehlgeschlagen");
        exit(EXIT_FAILURE);
    }

    printf("Server is successfuly listing on Port  %d...\n", PORT);



    FILE *file = fopen(argv[1], "rb");
    if(file == NULL){
        perror("Fehler: original.dat nicht gefunden");
        exit(EXIT_FAILURE);
    }

    fseek(file, 0, SEEK_END);
    long total_file_size = ftell(file);
    fclose(file);


    printf("File '%s' found! Size: %ld Bytes.\n",argv[1], total_file_size);

    // loop for connections
    
    
    int current_client_id= 0;
    
    
    while(1) {
        
        client_socket = accept(server_fd, (struct sockaddr *)&address, (socklen_t*)&addrlen);
        if (client_socket < 0) {
            perror("Accept failed");
            continue;
        }

        current_client_id++;
        printf("New Client is connected! Client number %d.\n",current_client_id);

        
        pid_t pid = fork();

        if (pid < 0) {
            perror("Fork failed");
            close(client_socket);
        } 
        else if (pid == 0) {
            
            close(server_fd); 

            
            uint32_t net_client_id, net_total_clients;
            
            
            if (recv(client_socket, &net_client_id, sizeof(net_client_id), 0) <= 0) {
                perror("[Child] Fehler beim Empfangen der Client-ID");
                exit(EXIT_FAILURE);
            }
            
            
            if (recv(client_socket, &net_total_clients, sizeof(net_total_clients), 0) <= 0) {
                perror("[Child] Fehler beim Empfangen der Gesamtanzahl");
                exit(EXIT_FAILURE);
            }

            
            int requested_id = ntohl(net_client_id);
            int total_clients = ntohl(net_total_clients);
            
            printf("[Child] Client bittet um Chunk %d von insgesamt %d.\n", requested_id, total_clients);

            
            long chunk_size = total_file_size / total_clients;
            long start_offset = (requested_id - 1) * chunk_size;
            long bytes_left_to_read = chunk_size;

            /
            if (requested_id == total_clients) {
                bytes_left_to_read = total_file_size - start_offset;
            }

            
            FILE *child_file = fopen(argv[1], "rb");
            fseek(child_file, start_offset, SEEK_SET);

            printf("[Child %d] Beginne Senden von %ld Bytes...\n", requested_id, bytes_left_to_read);

            
            uint32_t net_seq_num = htonl(requested_id);
            uint32_t net_payload_size = htonl(bytes_left_to_read);
            send(client_socket, &net_seq_num, sizeof(net_seq_num), 0);
            send(client_socket, &net_payload_size, sizeof(net_payload_size), 0);

            
            int buffer_size = 4096;
            char buffer[buffer_size];

            while (bytes_left_to_read > 0) {
                int read_now = buffer_size;
                if (bytes_left_to_read < buffer_size) {
                    read_now = bytes_left_to_read;
                }

                size_t bytes_read = fread(buffer, 1, read_now, child_file);
                if (bytes_read <= 0) { break; }

                send(client_socket, buffer, bytes_read, 0);
                bytes_left_to_read -= bytes_read; 
            }

            fclose(child_file);
            close(client_socket);
            printf("[Child %d] Job erledigt und beendet.\n", requested_id);
            exit(0); 
        } 
        else {
            
            close(client_socket); 
        }
    }

    return 0;
}