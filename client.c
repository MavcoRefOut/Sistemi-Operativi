#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <pthread.h>

#include "include/ipc.h"

static volatile int instance_running = 1;

typedef struct {
    int id;
    strategy_t strategia;
    shm_blackboard_t *blackboard;
    shm_diningroom_t *diningroom;
    shm_kitchen_t *kitchen;
    shm_cashdesk_t *cashdesk;
    int sem_id;
    int fatigue_q;
    staff_member_t info;
} worker_args_t;

// ---- SINCRONIZZAZIONE LAVAGNA (SEMAFORI IPC) ----

static void lock_blackboard(int sem_id) {
    struct sembuf sb;
    sb.sem_num = SEMIDX_BLACKBOARD;
    sb.sem_op = -1;
    sb.sem_flg = 0;
    semop(sem_id, &sb, 1);
}

static void unlock_blackboard(int sem_id) {
    struct sembuf sb;
    sb.sem_num = SEMIDX_BLACKBOARD;
    sb.sem_op = 1;
    sb.sem_flg = 0;
    semop(sem_id, &sb, 1);
}

void set_staff_role(worker_args_t *w, role_t ruolo, int table_idx) {
    lock_blackboard(w->sem_id);

    // Reset ruoli stazioni comuni per questo lavoratore[cite: 18, 41]
    if (w->blackboard->cook == w->id) w->blackboard->cook = -1;
    if (w->blackboard->cashier == w->id) w->blackboard->cashier = -1;
    if (w->blackboard->dishwasher == w->id) w->blackboard->dishwasher = -1;

    // Reset ruoli tavoli per questo lavoratore[cite: 18, 41]
    for (int t = 0; t < w->blackboard->tables_n; t++) {
        if (w->blackboard->tables[t].waiter == w->id)  w->blackboard->tables[t].waiter = -1;
        if (w->blackboard->tables[t].cleaner == w->id) w->blackboard->tables[t].cleaner = -1;
    }

    // Imposta nuovo ruolo[cite: 18, 41]
    switch (ruolo) {
        case ROLE_COOK:
            w->blackboard->cook = w->id;
            break;
        case ROLE_CASHIER:
            w->blackboard->cashier = w->id;
            break;
        case ROLE_DISHWASHER:
            w->blackboard->dishwasher = w->id;
            break;
        case ROLE_WAITER:
            if (table_idx >= 0 && table_idx < w->blackboard->tables_n) {
                w->blackboard->tables[table_idx].waiter = w->id;
            }
            break;
        case ROLE_HELPER:
            if (table_idx >= 0 && table_idx < w->blackboard->tables_n) {
                w->blackboard->tables[table_idx].cleaner = w->id;
            }
            break;
        case ROLE_NONE:
        default:
            break;
    }

    unlock_blackboard(w->sem_id);
}

// ---- ROUTINE DEI THREAD DEL PERSONALE ----

// ---- ROUTINE SPECIALIZZATA E DINAMICA SULLE ABILITÀ ----

void* worker_thread(void *arg) {
    worker_args_t *w = (worker_args_t*) arg;

    while (instance_running) {
        role_t ruolo_scelto = ROLE_NONE;
        int tavolo_target = -1;

        // =========================================================================
        // 1. STRATEGY REPUTATION: Priorità alla qualità relazionale
        // =========================================================================
        if (w->strategia == STRATEGY_REPUTATION) {
            // A. Cassa: Davide (ID 1) Socievolezza MED
            if (w->cashdesk->pending_payments > 0) {
                if (w->id == 1 || (w->blackboard->cashier == -1 && w->id == 0)) {
                    ruolo_scelto = ROLE_CASHIER;
                }
            }

            // B. Prende Ordini: Paolo (ID 0) e Alessio (ID 2) Pazienza HIGH
            if (ruolo_scelto == ROLE_NONE) {
                for (int t = 0; t < w->diningroom->tables_n; t++) {
                    table_t *tavolo = &w->diningroom->tables[t];
                    if (tavolo->state == TABLE_TAKEN && w->kitchen->food_ready[t] == TR_FALSE 
                        && tavolo->food_qty == LVL_NONE && w->blackboard->tables[t].waiter == -1) {
                        if (w->id == 0 || w->id == 2 || w->blackboard->tables[t].waiter == -1) {
                            ruolo_scelto = ROLE_WAITER;
                            tavolo_target = t;
                            break;
                        }
                    }
                }
            }

            // C. Cucina: Alessio (ID 2) e Stefano (ID 3) Professionalità MED
            if (ruolo_scelto == ROLE_NONE && w->kitchen->pending_orders > 0) {
                if (w->id == 2 || w->id == 3 || w->blackboard->cook == -1) {
                    ruolo_scelto = ROLE_COOK;
                }
            }
        } 
        // =========================================================================
        // 2. STRATEGY PROFIT: Priorità alla velocità pura
        // =========================================================================
        else {
            // A. Cassa ultra veloce: Paolo (ID 0) Cassiere HIGH
            if (w->cashdesk->pending_payments > 0) {
                if (w->id == 0 || w->blackboard->cashier == -1) {
                    ruolo_scelto = ROLE_CASHIER;
                }
            }

            // B. Cucina veloce: Stefano (ID 3) e Alessio (ID 2) Cuoco HIGH
            if (ruolo_scelto == ROLE_NONE && w->kitchen->pending_orders > 0) {
                if (w->id == 3 || w->id == 2 || w->blackboard->cook == -1) {
                    ruolo_scelto = ROLE_COOK;
                }
            }
        }

        // =========================================================================
        // 3. COMPITI COMUNI SALA & CUCINA (Consegna Cibo, Pulizia Tavoli, Lavapiatti)
        // =========================================================================
        if (ruolo_scelto == ROLE_NONE) {
            // Lavapiatti preventivo se i piatti scendono
            if ((w->kitchen->clean_plates <= LVL_LOW) && (w->kitchen->dirty_plates > LVL_NONE)) {
                if (w->blackboard->dishwasher == -1 && (w->id == 1 || w->id == 3)) {
                    ruolo_scelto = ROLE_DISHWASHER;
                }
            }

            // Scansione della sala (Senza bloccare con i semafori in lettura!)
            if (ruolo_scelto == ROLE_NONE) {
                for (int t = 0; t < w->diningroom->tables_n; t++) {
                    table_t *tavolo = &w->diningroom->tables[t];

                    // Pulizia rapida tavoli liberati/sporchi
                    if ((tavolo->state == TABLE_FREED || (tavolo->state == TABLE_TAKEN && tavolo->dirt_level > LVL_NONE)) 
                        && w->blackboard->tables[t].cleaner == -1) {
                        ruolo_scelto = ROLE_HELPER;
                        tavolo_target = t;
                        break;
                    }

                    // Consegna immediata cibo pronto
                    if (tavolo->state == TABLE_TAKEN && w->kitchen->food_ready[t] == TR_TRUE 
                        && w->blackboard->tables[t].waiter == -1) {
                        ruolo_scelto = ROLE_WAITER;
                        tavolo_target = t;
                        break;
                    }

                    // Presa ordini generica di backup
                    if (tavolo->state == TABLE_TAKEN && w->kitchen->food_ready[t] == TR_FALSE 
                        && tavolo->food_qty == LVL_NONE && w->blackboard->tables[t].waiter == -1) {
                        ruolo_scelto = ROLE_WAITER;
                        tavolo_target = t;
                        break;
                    }
                }
            }
        }

        // Se l'istanza si è chiusa mentre eseguivamo il ciclo, interrompiamo senza accedere alla SHM
        if (!instance_running) break;

        // Scrittura sincronizzata solo quando aggiorniamo il ruolo sulla Lavagna
        set_staff_role(w, ruolo_scelto, tavolo_target);

        // Pausa di 10ms per non intasare l'interfaccia IPC durante la verifica a velocità 1000
        usleep(10000);
    }

    // Rilascio ruoli alla chiusura
    set_staff_role(w, ROLE_NONE, -1);
    pthread_exit(NULL);
}

// ---- MAIN PRINCIPALE ----

int main(int argc, char *argv[]) {
    strategy_t strategia = STRATEGY_PROFIT;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--strategy") == 0 && i + 1 < argc) {
            if (strcmp(argv[i + 1], "reputation") == 0) {
                strategia = STRATEGY_REPUTATION;
            }
        }
    }

    printf("[CLIENT] Avvio client con strategia: %s\n", 
           strategia == STRATEGY_PROFIT ? "PROFITTO" : "REPUTAZIONE");

    key_t key_c2s     = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_C2S);
    key_t key_s2c     = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_S2C);
    key_t key_fatigue = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_FATIGUE);
    key_t key_dining  = ftok(TRATTORIA_FTOK_PATH, PROJ_DININGROOM);
    key_t key_kitchen = ftok(TRATTORIA_FTOK_PATH, PROJ_KITCHEN);
    key_t key_board   = ftok(TRATTORIA_FTOK_PATH, PROJ_BLACKBOARD);
    key_t key_cash    = ftok(TRATTORIA_FTOK_PATH, PROJ_CASHDESK);
    key_t key_sem     = ftok(TRATTORIA_FTOK_PATH, PROJ_SEM);

    if (key_c2s == -1 || key_s2c == -1) {
        perror("[CLIENT] Errore ftok");
        return EXIT_FAILURE;
    }

    int q_c2s = msgget(key_c2s, 0666);
    int q_s2c = msgget(key_s2c, 0666);

    if (q_c2s == -1 || q_s2c == -1) {
        perror("[CLIENT] Errore msgget");
        return EXIT_FAILURE;
    }

    // Saluto al Server
    msg_hello_t hello;
    memset(&hello, 0, sizeof(msg_hello_t));
    hello.mtype = MSGTYPE_HELLO;
    hello.pid = getpid();
    hello.has_strategy = TR_TRUE;
    hello.strategy = strategia;
    hello.studentid_n = 3;

    strncpy(hello.studentids[0], "VR518342", STUDENTID_MAXLEN);
    strncpy(hello.studentids[1], "VR517272", STUDENTID_MAXLEN);
    strncpy(hello.studentids[2], "VR251121", STUDENTID_MAXLEN);

    if (msgsnd(q_c2s, &hello, sizeof(msg_hello_t) - sizeof(long), 0) == -1) {
        perror("[CLIENT] Errore msgsnd Saluto");
        return EXIT_FAILURE;
    }

    // Benvenuto dal Server[cite: 23, 41]
    msg_welcome_t welcome;
    if (msgrcv(q_s2c, &welcome, sizeof(msg_welcome_t) - sizeof(long), MSGTYPE_WELCOME, 0) == -1) {
        perror("[CLIENT] Errore msgrcv Benvenuto");
        return EXIT_FAILURE;
    }

    printf("[CLIENT] Handshake OK. Staff: %d, Tavoli: %d\n", welcome.staff_n, welcome.tables_n);

    // Memorie Condivise[cite: 18, 41]
    int shm_board_id = shmget(key_board, sizeof(shm_blackboard_t), 0666);
    int shm_din_id   = shmget(key_dining, sizeof(shm_diningroom_t), 0666);
    int shm_kit_id   = shmget(key_kitchen, sizeof(shm_kitchen_t), 0666);
    int shm_cash_id  = shmget(key_cash, sizeof(shm_cashdesk_t), 0666);
    int sem_id       = semget(key_sem, SEM_NSEMS, 0666);
    int q_fatigue    = msgget(key_fatigue, 0666);

    if (shm_board_id == -1 || shm_din_id == -1 || shm_kit_id == -1 || shm_cash_id == -1 || sem_id == -1) {
        perror("[CLIENT] Errore SHM o Semafori");
        return EXIT_FAILURE;
    }

    shm_blackboard_t *shm_board = (shm_blackboard_t*) shmat(shm_board_id, NULL, 0);
    shm_diningroom_t *shm_din   = (shm_diningroom_t*) shmat(shm_din_id, NULL, SHM_RDONLY);
    shm_kitchen_t    *shm_kit   = (shm_kitchen_t*) shmat(shm_kit_id, NULL, SHM_RDONLY);
    shm_cashdesk_t   *shm_cash  = (shm_cashdesk_t*) shmat(shm_cash_id, NULL, SHM_RDONLY);

    pthread_t threads[MAX_STAFF];
    worker_args_t args[MAX_STAFF];

    // UNICO CICLO EVENTI MESSAGGI DAL SERVER[cite: 23, 41]
    typedef union {
        long mtype;
        msg_instance_t instance;
        msg_end_t end;
        msg_instance_done_t done;
    } generic_msg_t;

    generic_msg_t msg;

    while (1) {
        if (msgrcv(q_s2c, &msg, sizeof(generic_msg_t) - sizeof(long), 0, 0) == -1) {
            perror("[CLIENT] Errore msgrcv principali");
            break;
        }

        // 1. Inizio Istanza[cite: 23, 41]
        if (msg.mtype == MSGTYPE_INSTANCE) {
            printf("\n--- INIZIO ISTANZA %d (Velocità: %d, Famiglie: %d) ---\n", 
                   msg.instance.instance_id, msg.instance.speed, msg.instance.families_n);

            instance_running = 1;

            for (int i = 0; i < welcome.staff_n; i++) {
                args[i].id = i;
                args[i].strategia = (welcome.verify_mode && welcome.imposed_strategy != STRATEGY_NONE) ? 
                                     welcome.imposed_strategy : strategia;
                args[i].blackboard = shm_board;
                args[i].diningroom = shm_din;
                args[i].kitchen    = shm_kit;
                args[i].cashdesk   = shm_cash;
                args[i].sem_id     = sem_id;
                args[i].fatigue_q  = q_fatigue;
                args[i].info       = welcome.staff[i];

                pthread_create(&threads[i], NULL, worker_thread, &args[i]);
            }
        } 
        // 2. Fine Istanza Corrente[cite: 23, 41]
        else if (msg.mtype == MSGTYPE_INSTANCE_DONE) {
            printf("[CLIENT] Fine Istanza %d! Tempo: %.2f s | Score: %s\n", 
                   msg.done.instance_id, msg.done.total_families_time, msg.done.average_families_score_review);

            instance_running = 0;

            for (int i = 0; i < welcome.staff_n; i++) {
                pthread_join(threads[i], NULL);
            }
            printf("--- ISTANZA %d COMPLETATA ---\n", msg.done.instance_id);
        } 
        // 3. Fine Simulazione Globale[cite: 23, 41]
        else if (msg.mtype == MSGTYPE_END) {
            printf("[CLIENT] Ricevuto MSGTYPE_END. Termino.\n");
            break;
        }
    }

    shmdt(shm_board);
    shmdt(shm_din);
    shmdt(shm_kit);
    shmdt(shm_cash);

    return EXIT_SUCCESS;
}
