#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

enum { EVENT_COUNT = 5 };

struct event {
    int number;
};

static struct {
    pthread_mutex_t mutex;
    pthread_cond_t changed;
    const struct event *data;
    bool stopping;
} monitor = {
    .mutex = PTHREAD_MUTEX_INITIALIZER,
    .changed = PTHREAD_COND_INITIALIZER,
};

static void stop_monitor(void)
{
    pthread_mutex_lock(&monitor.mutex);
    monitor.stopping = true;
    pthread_cond_broadcast(&monitor.changed);
    pthread_mutex_unlock(&monitor.mutex);
}

static void *produce(void *arg)
{
    struct event *event = arg;

    for (int number = 1; number <= EVENT_COUNT; ++number) {
        sleep(1);
        pthread_mutex_lock(&monitor.mutex);
        while (monitor.data != NULL) {
            pthread_cond_wait(&monitor.changed, &monitor.mutex);
        }

        event->number = number;
        monitor.data = event;
        printf("Producer: sent event %d\n", event->number);
        pthread_cond_signal(&monitor.changed);
        pthread_mutex_unlock(&monitor.mutex);
    }

    stop_monitor();
    return NULL;
}

static void *consume(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&monitor.mutex);
    for (;;) {
        while (monitor.data == NULL && !monitor.stopping) {
            pthread_cond_wait(&monitor.changed, &monitor.mutex);
        }
        if (monitor.data == NULL) {
            break;
        }

        printf("Consumer: handled event %d\n", monitor.data->number);
        monitor.data = NULL;
        pthread_cond_signal(&monitor.changed);
    }
    pthread_mutex_unlock(&monitor.mutex);
    return NULL;
}

int main(void)
{
    pthread_t producer;
    pthread_t consumer;
    struct event event;

    setvbuf(stdout, NULL, _IOLBF, 0);
    int error = pthread_create(&consumer, NULL, consume, NULL);
    if (error != 0) {
        fprintf(stderr, "Could not start consumer: %s\n", strerror(error));
        return EXIT_FAILURE;
    }

    error = pthread_create(&producer, NULL, produce, &event);
    if (error != 0) {
        fprintf(stderr, "Could not start producer: %s\n", strerror(error));
        stop_monitor();
    } else {
        pthread_join(producer, NULL);
    }
    pthread_join(consumer, NULL);
    pthread_cond_destroy(&monitor.changed);
    pthread_mutex_destroy(&monitor.mutex);

    return error == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
