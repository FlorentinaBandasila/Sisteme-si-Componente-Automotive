#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <pthread.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/ioctl.h>
#include <net/if.h>
#include <linux/can.h>
#include <linux/can/raw.h>
#include <fcntl.h>
#include <errno.h>
#include <time.h> 

// sporadic
typedef struct {
    int socket_fd;
    struct can_frame frame;
    int period_ms; 
} can_message_t;

typedef struct {
    int id_active;
    unsigned int can_id;
    struct timeval last_time;
    double periods[10];
    int period_count;
} can_id_info_t;

can_message_t messages[10];
int frame_count = 0;
can_id_info_t id_infos[1024];

double time_diff_ms(struct timeval *start, struct timeval *end) {
    double start_ms = (start->tv_sec * 1000.0) + (start->tv_usec / 1000.0);
    double end_ms = (end->tv_sec * 1000.0) + (end->tv_usec / 1000.0);
    return end_ms - start_ms;
}

// periodic sender
void *periodic_sender(void *arg) {
    can_message_t *msg = (can_message_t *)arg;
    while (1) {
        if (write(msg->socket_fd, &(msg->frame), sizeof(struct can_frame)) != sizeof(struct can_frame)) {
            perror("[Periodic Sender] Send error");
        } else {
            printf("[Periodic Sender] [PERIODIC %dms] Sent ID=0x%X DLC=%d\n", 
                   msg->period_ms, msg->frame.can_id, msg->frame.can_dlc);
        }
        usleep(msg->period_ms * 1000);
    }
    return NULL;
}

// sporadic sender
void *sporadic_sender(void *arg) {
    can_message_t *msg = (can_message_t *)arg;
    while (1) {
        int random_delay = (rand() % 4000) + 1000;
        usleep(random_delay * 1000);
        if (write(msg->socket_fd, &(msg->frame), sizeof(struct can_frame)) != sizeof(struct can_frame)) {
            perror("[Sporadic Sender] Send error");
        } else {
            printf("[Sporadic Sender] [SPORADIC after %dms] Sent ID=0x%X DLC=%d\n",
                   random_delay, msg->frame.can_id, msg->frame.can_dlc);
        }
    }
    return NULL;
}

// in functie de caz, se vor forma care un thread pentru cele 2 tipuri
void *sender_thread(void *arg) {
    int s = *(int *)arg;

    printf("[Sender] Starting to send %d frames...\n", frame_count);

    for (int i = 0; i < frame_count; i++) {
        pthread_t tid;
        if (messages[i].period_ms == 0) {
            pthread_create(&tid, NULL, sporadic_sender, &messages[i]);
        } else {
            pthread_create(&tid, NULL, periodic_sender, &messages[i]);
        }
    }

    return NULL;
}

void *receiver_thread(void *arg) {
    int s = *(int *)arg;
    struct can_frame frame;
    fd_set read_fds;
    struct timeval timeout;

    memset(id_infos, 0, sizeof(id_infos));

    printf("[Receiver] Started monitoring CAN bus...\n");

    while (1) {
        FD_ZERO(&read_fds);
        FD_SET(s, &read_fds);
        timeout.tv_sec = 2;
        timeout.tv_usec = 0;

        int ret = select(s + 1, &read_fds, NULL, NULL, &timeout);
        /* if (ret < 0) {
            perror("[Receiver] Select error");
            break;
        } else if (ret == 0) {
            printf("[Receiver] Timeout waiting for CAN frame.\n");
            continue;
        } */

        if (FD_ISSET(s, &read_fds)) {
            ssize_t nbytes = read(s, &frame, sizeof(frame));
            if (nbytes < 0) {
                perror("[Receiver] Read error");
                break;
            }

            struct timeval now;
            gettimeofday(&now, NULL);

            unsigned int can_id = frame.can_id;
            int found = 0;
            for (int i = 0; i < 1024; i++) {
                if (id_infos[i].id_active && id_infos[i].can_id == can_id) {
                    double diff = time_diff_ms(&id_infos[i].last_time, &now);
                    if (diff > 5.0) {
                        if (id_infos[i].period_count < 10) {
                            id_infos[i].periods[id_infos[i].period_count++] = diff;
                        }
                    }
                    id_infos[i].last_time = now;
                    found = 1;
                    break;
                }
            }

            if (!found) {
                for (int i = 0; i < 1024; i++) {
                    if (!id_infos[i].id_active) {
                        id_infos[i].id_active = 1;
                        id_infos[i].can_id = can_id;
                        id_infos[i].last_time = now;
                        id_infos[i].period_count = 0;
                        break;
                    }
                }
            }

            printf("[Receiver] Received Frame: ID=0x%X DLC=%d\n", frame.can_id, frame.can_dlc);

            for (int i = 0; i < 1024; i++) {
                if (id_infos[i].id_active && id_infos[i].can_id == can_id && id_infos[i].period_count >= 5) {
                    double avg = 0.0;
                    for (int j = 0; j < id_infos[i].period_count; j++) {
                        avg += id_infos[i].periods[j];
                    }
                    avg /= id_infos[i].period_count;

                    int consistent = 1;
                    for (int j = 0; j < id_infos[i].period_count; j++) {
                        double delta = id_infos[i].periods[j];
                        if (delta < avg * (1.0 - 0.1) ||
                            delta > avg * (1.0 + 0.1)) {
                            consistent = 0;
                            break;
                        }
                    }

                    if (consistent) {
                        printf("[Receiver] >> Frame ID 0x%X is PERIODIC, estimated period = %.1f ms\n", can_id, avg);
                    } else {
                        printf("[Receiver] >> Frame ID 0x%X is SPORADIC\n", can_id);
                    }

                    id_infos[i].period_count = 0;
                }
            }
        }
    }

    return NULL;
}

int main() {
    int s;
    struct sockaddr_can addr;
    struct ifreq ifr;
    FILE *file;
    char line[256];
    pthread_t sender_tid, receiver_tid;

    srand(time(NULL)); 

    // Open CAN socket
    s = socket(PF_CAN, SOCK_RAW, CAN_RAW);
    if (s < 0) {
        perror("Socket");
        return 1;
    }

    strcpy(ifr.ifr_name, "vcan0");
    if (ioctl(s, SIOCGIFINDEX, &ifr) < 0) {
        perror("ioctl");
        return 1;
    }

    addr.can_family = AF_CAN;
    addr.can_ifindex = ifr.ifr_ifindex;

    if (bind(s, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("Bind");
        return 1;
    }

    printf("[Main] CAN socket ready on vcan0\n");

    // Load frames.txt
    file = fopen("frames.txt", "r");
    if (!file) {
        perror("Frames file open");
        close(s);
        return 1;
    }

    while (fgets(line, sizeof(line), file) && frame_count < 10) {
        unsigned int can_id;
        int dlc, period_ms;
        unsigned int data[8] = {0};

        int tokens = sscanf(line, "%x %d %x %x %x %x %x %x %x %x %d",
                            &can_id, &dlc,
                            &data[0], &data[1], &data[2], &data[3],
                            &data[4], &data[5], &data[6], &data[7],
                            &period_ms);

        if (tokens < (2 + dlc + 1)) {
            fprintf(stderr, "[Main] Invalid frame line: %s", line);
            continue;
        }

        messages[frame_count].socket_fd = s;
        messages[frame_count].frame.can_id = can_id;
        messages[frame_count].frame.can_dlc = dlc;
        messages[frame_count].period_ms = period_ms;

        for (int i = 0; i < dlc; i++) {
            messages[frame_count].frame.data[i] = (unsigned char)data[i];
        }

        frame_count++;
    }

    fclose(file);

    // Start sender and receiver threads
    pthread_create(&sender_tid, NULL, sender_thread, &s);
    pthread_create(&receiver_tid, NULL, receiver_thread, &s);

    // Wait forever
    pthread_join(sender_tid, NULL);
    pthread_join(receiver_tid, NULL);

    close(s);
    return 0;
}

