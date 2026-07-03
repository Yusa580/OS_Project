#include <stdio.h>  
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

#define PORT 9090

int main() {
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

    // loop for connections
    while(1) {
        
        client_socket = accept(server_fd, (struct sockaddr *)&address, (socklen_t*)&addrlen);
        if (client_socket < 0) {
            perror("Accept failed");
            continue;
        }

        printf("New Client connteced! Creating Child prozess...\n");

        
        pid_t pid = fork();

        if (pid < 0) {
            perror("Fork failed");
            close(client_socket);
        } 
        else if (pid == 0) {
            
            close(server_fd); 

            
            uint32_t seq_num = htonl(1);       
            uint32_t payload_size = htonl(400); 

            
            send(client_socket, &seq_num, sizeof(seq_num), 0);
            send(client_socket, &payload_size, sizeof(payload_size), 0);

            
            int dummy_data[100];
            for(int i = 0; i < 100; i++) {
                dummy_data[i] = 42;
            }
            send(client_socket, dummy_data, sizeof(dummy_data), 0);

            printf("Child has send Header and Dummy data. Termiante Child.\n");
            
            
            close(client_socket);
            exit(0); 
        } 
        else {
            
            close(client_socket); 
        }
    }

    return 0;
}