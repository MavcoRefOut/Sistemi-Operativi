#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <pthread.h>

#include "include/ipc.h"

static volatile int instance_running = 0;

typedef struct {
    int id;
    int speed;
    strategy_t strategia;
    shm_blackboard_t *blackboard;
    shm_diningroom_t *diningroom;
    shm_kitchen_t *kitchen;
    shm_cashdesk_t *cashdesk;
    int sem_id;
    int fatigue_q;
    staff_member_t info;

    role_t current_role;
    int current_table;
    int task_ticks;
    int table_cursor;
    level_t fatigue[NUM_ROLES];
} worker_args_t;

// ---- SINCRONIZZAZIONE LAVAGNA ----

static void lock_blackboard(int sem_id) {
    struct sembuf sb = { .sem_num = SEMIDX_BLACKBOARD, .sem_op = -1, .sem_flg = 0 };
    while (semop(sem_id, &sb, 1) == -1 && errno == EINTR);
}

static void unlock_blackboard(int sem_id) {
    struct sembuf sb = { .sem_num = SEMIDX_BLACKBOARD, .sem_op = 1, .sem_flg = 0 };
    while (semop(sem_id, &sb, 1) == -1 && errno == EINTR);
}

static void assign_role_locked(worker_args_t *w, role_t new_role, int new_table) {
    if (w->blackboard->cook == w->id) w->blackboard->cook = -1;
    if (w->blackboard->cashier == w->id) w->blackboard->cashier = -1;
    if (w->blackboard->dishwasher == w->id) w->blackboard->dishwasher = -1;
    for (int t = 0; t < w->blackboard->tables_n; t++) {
        if (w->blackboard->tables[t].waiter == w->id) w->blackboard->tables[t].waiter = -1;
        if (w->blackboard->tables[t].cleaner == w->id) w->blackboard->tables[t].cleaner = -1;
    }

    w->current_role = new_role;
    w->current_table = new_table;
    w->task_ticks = (new_role != ROLE_NONE) ? 1 : 0;

    switch (new_role) {
        case ROLE_COOK:       w->blackboard->cook = w->id; break;
        case ROLE_CASHIER:    w->blackboard->cashier = w->id; break;
        case ROLE_DISHWASHER: w->blackboard->dishwasher = w->id; break;
        case ROLE_WAITER:     w->blackboard->tables[new_table].waiter = w->id; break;
        case ROLE_HELPER:     w->blackboard->tables[new_table].cleaner = w->id; break;
        default: break;
    }
}

// Verifica se la cucina ha ordini in coda oppure un ordine già estratto ma ancora in cottura
static int kitchen_has_work(worker_args_t *w) {
    if (w->kitchen->pending_orders > 0) return 1;
    for (int t = 0; t < w->diningroom->tables_n; t++) {
        table_t *tav = &w->diningroom->tables[t];
        if (tav->state == TABLE_TAKEN && tav->food_qty != LVL_NONE &&
            w->kitchen->food_ready[t] == TR_FALSE) {
            return 1;
        }
    }
    return 0;
}

// ---- FUNZIONE UNICA DI VALUTAZIONE: BONUS IDONEITÀ - MALUS STANCHEZZA ----

static int valuta_lavoratore(worker_args_t *w, role_t ruolo, int fase_ordine) {
    if (w->fatigue[ruolo] >= LVL_HIGH) {
        return -1000;
    }

    param_bucket_t *sk = w->info.skills;
    param_bucket_t *tr = w->info.traits;
    int bonus = 0;

    // 1. CALCOLO BONUS (Abilità pure per Profit, Tratti puri per Reputation)
    if (w->strategia == STRATEGY_PROFIT) {
        switch (ruolo) {
            case ROLE_WAITER:     bonus = sk[SKILL_WAITER] * 80; break;
            case ROLE_COOK:       bonus = sk[SKILL_COOK] * 80;   break;
            case ROLE_CASHIER:    bonus = sk[SKILL_CASHIER] * 80; break;
            case ROLE_HELPER:
            case ROLE_DISHWASHER: bonus = sk[SKILL_HELPER] * 70; break;
            default: break;
        }
        bonus += tr[TRAIT_RESISTANCE] * 8;
    } else { // STRATEGY_REPUTATION
        switch (ruolo) {
            case ROLE_WAITER:
                if (fase_ordine) {
                    bonus = (tr[TRAIT_PATIENCE] * 60) + (tr[TRAIT_PROFESSIONALITY] * 45);
                    if (tr[TRAIT_PATIENCE] == PARAM_LOW) bonus -= 120;
                } else {
                    bonus = (tr[TRAIT_PROFESSIONALITY] * 60) + (tr[TRAIT_PATIENCE] * 20) + (tr[TRAIT_RESISTANCE] * 5);
                    if (tr[TRAIT_PROFESSIONALITY] == PARAM_LOW) bonus -= 120;
                }
                break;

            case ROLE_COOK:
                bonus = (tr[TRAIT_PROFESSIONALITY] * 70) + (tr[TRAIT_RESISTANCE] * 5);
                if (tr[TRAIT_PROFESSIONALITY] == PARAM_LOW) bonus -= 130;
                break;

            case ROLE_CASHIER:
                bonus = (tr[TRAIT_SOCIABILITY] * 75) + (tr[TRAIT_PATIENCE] * 15);
                if (tr[TRAIT_SOCIABILITY] == PARAM_LOW) bonus -= 130;
                break;

            case ROLE_HELPER:
            case ROLE_DISHWASHER:
                bonus = (sk[SKILL_HELPER] * 20) + (tr[TRAIT_RESISTANCE] * 10)
                        - (tr[TRAIT_PATIENCE] + tr[TRAIT_SOCIABILITY] + tr[TRAIT_PROFESSIONALITY]) * 12;
                break;

            default: break;
        }
    }

    // 2. CALCOLO MALUS STANCHEZZA
    int malus = 0;
    if (w->fatigue[ruolo] == LVL_LOW) {
        malus = (tr[TRAIT_RESISTANCE] == PARAM_LOW) ? 35 : 15;
    } else if (w->fatigue[ruolo] == LVL_MED) {
        malus = (w->strategia == STRATEGY_PROFIT) ? 70 : 125;
    }

    return bonus - malus;
}

// ---- THREAD PERSONALE ----

void* worker_thread(void *arg) {
    worker_args_t *w = (worker_args_t*) arg;
    w->current_role = ROLE_NONE;
    w->current_table = -1;
    w->task_ticks = 0;
    int n_tables = w->diningroom->tables_n;
    w->table_cursor = (n_tables > 0) ? (w->id % n_tables) : 0;
    memset(w->fatigue, LVL_NONE, sizeof(w->fatigue));

    // Profit ultra-reattivo; Reputation con pacing più calmo anche a speed=1000
    useconds_t sleep_us;
    if (w->strategia == STRATEGY_PROFIT) {
        sleep_us = (w->speed > 0) ? (4000 / w->speed) : 500;
        if (sleep_us < 40) sleep_us = 40;
    } else {
        sleep_us = (w->speed > 0) ? (35000 / w->speed) : 2000;
        if (sleep_us < 180) sleep_us = 180;
    }

    int cash_wait_ticks = 0;

    while (instance_running) {
        // 1. Aggiorna stanchezza
        msg_fatigue_t fmsg;
        while (msgrcv(w->fatigue_q, &fmsg, sizeof(msg_fatigue_t) - sizeof(long), w->id + 1, IPC_NOWAIT) != -1) {
            if (fmsg.role >= 0 && fmsg.role < NUM_ROLES) {
                w->fatigue[fmsg.role] = fmsg.new_lvl;
            }
        }

        // Anti-starvation cassa a fine turno
        if (w->cashdesk->pending_payments > 0 && w->blackboard->cashier == -1) {
            cash_wait_ticks++;
        } else {
            cash_wait_ticks = 0;
        }
        int cash_starving = (cash_wait_ticks > 15);

        // 2. Mantiene il compito corrente finché attivo
        int max_ticks = (w->strategia == STRATEGY_PROFIT) ? 90 : 40;
        int keep_task = 0;
        if (w->current_role != ROLE_NONE && w->task_ticks < max_ticks && w->fatigue[w->current_role] < LVL_MED) {
            switch (w->current_role) {
                case ROLE_COOK:       keep_task = (w->kitchen->clean_plates > LVL_NONE) && kitchen_has_work(w); break;
                case ROLE_CASHIER:    keep_task = (w->cashdesk->pending_payments > 0); break;
                case ROLE_DISHWASHER: keep_task = (w->task_ticks < 35) && (w->kitchen->clean_plates < LVL_HIGH); break;
                case ROLE_HELPER: {
                    table_t *t = &w->diningroom->tables[w->current_table];
                    keep_task = !cash_starving &&
                                (t->state != TABLE_TAKEN && (t->state == TABLE_FREED || t->dirt_level > LVL_NONE) && w->task_ticks < 10);
                    break;
                }
                case ROLE_WAITER: {
                    table_t *t = &w->diningroom->tables[w->current_table];
                    int ord = (t->state == TABLE_TAKEN && t->food_qty == LVL_NONE &&
                               w->kitchen->food_ready[w->current_table] == TR_FALSE);
                    int srv = (t->state == TABLE_TAKEN && w->kitchen->food_ready[w->current_table] == TR_TRUE);
                    keep_task = (ord || srv);
                    break;
                }
                default: break;
            }
        }

        if (keep_task) {
            w->task_ticks++;
            usleep(sleep_us);
            continue;
        }

        // 3. Sezione critica: scelta atomica del miglior compito
        lock_blackboard(w->sem_id);
        if (!instance_running) {
            unlock_blackboard(w->sem_id);
            break;
        }

        assign_role_locked(w, ROLE_NONE, -1);

        role_t best_role = ROLE_NONE;
        int best_table = -1;
        int best_score = -9999;

        // Cassa
        if (w->cashdesk->pending_payments > 0 && w->blackboard->cashier == -1) {
            int val = valuta_lavoratore(w, ROLE_CASHIER, 0);
            if (w->strategia == STRATEGY_PROFIT || val > 0 || cash_starving) {
                int cash_urg = cash_starving ? 250 : ((w->strategia == STRATEGY_PROFIT) ? 120 : 80);
                int s = val + cash_urg + (w->cashdesk->pending_payments * 6);
                if (s > best_score) { best_score = s; best_role = ROLE_CASHIER; best_table = -1; }
            }
        }

        // Cucina
        if (w->kitchen->clean_plates > LVL_NONE && kitchen_has_work(w) && w->blackboard->cook == -1) {
            int val = valuta_lavoratore(w, ROLE_COOK, 0);
            if (w->strategia == STRATEGY_PROFIT || val > 0) {
                int cook_urg = (w->strategia == STRATEGY_PROFIT) ? 125 : 70;
                int s = val + cook_urg + (w->kitchen->pending_orders * 6);
                if (s > best_score) { best_score = s; best_role = ROLE_COOK; best_table = -1; }
            }
        }

        // Lavapiatti
        if (w->blackboard->dishwasher == -1 &&
            (w->kitchen->clean_plates <= LVL_LOW || w->kitchen->dirty_plates >= LVL_MED)) {
            int urg = (w->kitchen->clean_plates == LVL_NONE) ? 150 : 75;
            int s = valuta_lavoratore(w, ROLE_DISHWASHER, 0) + urg;
            if (s > best_score) { best_score = s; best_role = ROLE_DISHWASHER; best_table = -1; }
        }

        // Tavoli: scansione circolare tramite table_cursor
        for (int i = 0; i < n_tables; i++) {
            int t = (w->table_cursor + i) % n_tables;
            table_t *tav = &w->diningroom->tables[t];

            // Pulizia tavolo
            if (tav->state != TABLE_TAKEN && (tav->state == TABLE_FREED || tav->dirt_level > LVL_NONE) &&
                (!cash_starving || tav->dirt_level > LVL_NONE) &&
                w->blackboard->tables[t].cleaner == -1) {
                int clean_urg = (w->strategia == STRATEGY_PROFIT) ? 110 : 80;
                int s = valuta_lavoratore(w, ROLE_HELPER, 0) + clean_urg;
                if (s > best_score) { best_score = s; best_role = ROLE_HELPER; best_table = t; }
            }

            // Consegna cibo pronto
            if (tav->state == TABLE_TAKEN && w->kitchen->food_ready[t] == TR_TRUE &&
                w->blackboard->tables[t].waiter == -1) {
                int val = valuta_lavoratore(w, ROLE_WAITER, 0);
                if (w->strategia == STRATEGY_PROFIT || val > 0) {
                    int srv_urg = (w->strategia == STRATEGY_PROFIT) ? 130 : 80;
                    int s = val + srv_urg;
                    if (s > best_score) { best_score = s; best_role = ROLE_WAITER; best_table = t; }
                }
            }

            // Presa ordine
            if (tav->state == TABLE_TAKEN && tav->food_qty == LVL_NONE &&
                w->kitchen->food_ready[t] == TR_FALSE &&
                w->blackboard->tables[t].waiter == -1) {
                int val = valuta_lavoratore(w, ROLE_WAITER, 1);
                if (w->strategia == STRATEGY_PROFIT || val > 0) {
                    int ord_urg = (w->strategia == STRATEGY_PROFIT) ? 110 : 70;
                    int s = val + ord_urg;
                    if (s > best_score) { best_score = s; best_role = ROLE_WAITER; best_table = t; }
                }
            }
        }

        if (best_role != ROLE_NONE) {
            if (best_table >= 0 && n_tables > 0) {
                w->table_cursor = (best_table + 1) % n_tables;
            }
            assign_role_locked(w, best_role, best_table);
        }

        unlock_blackboard(w->sem_id);
        usleep(sleep_us);
    }

    lock_blackboard(w->sem_id);
    assign_role_locked(w, ROLE_NONE, -1);
    unlock_blackboard(w->sem_id);

    return NULL;
}

// ---- MAIN ----

int main(int argc, char *argv[]) {
    strategy_t strategia = STRATEGY_PROFIT;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--strategy") == 0 && i + 1 < argc) {
            if (strcmp(argv[i + 1], "reputation") == 0) strategia = STRATEGY_REPUTATION;
            else if (strcmp(argv[i + 1], "profit") == 0) strategia = STRATEGY_PROFIT;
        }
    }

    printf("[CLIENT] Avvio client con strategia: %s\n",
           strategia == STRATEGY_PROFIT ? "PROFITTO" : "REPUTAZIONE");
    fflush(stdout);

    key_t key_c2s     = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_C2S);
    key_t key_s2c     = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_S2C);
    key_t key_fatigue = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_FATIGUE);
    key_t key_dining  = ftok(TRATTORIA_FTOK_PATH, PROJ_DININGROOM);
    key_t key_kitchen = ftok(TRATTORIA_FTOK_PATH, PROJ_KITCHEN);
    key_t key_board   = ftok(TRATTORIA_FTOK_PATH, PROJ_BLACKBOARD);
    key_t key_cash    = ftok(TRATTORIA_FTOK_PATH, PROJ_CASHDESK);
    key_t key_sem     = ftok(TRATTORIA_FTOK_PATH, PROJ_SEM);

    int q_c2s     = msgget(key_c2s, 0666);
    int q_s2c     = msgget(key_s2c, 0666);
    int q_fatigue = msgget(key_fatigue, 0666);

    if (q_c2s == -1 || q_s2c == -1 || q_fatigue == -1) {
        perror("[CLIENT] Errore msgget");
        return EXIT_FAILURE;
    }

    msg_hello_t hello = {
        .mtype = MSGTYPE_HELLO,
        .pid = getpid(),
        .studentid_n = 3,
        .has_strategy = TR_TRUE,
        .strategy = strategia
    };
    strncpy(hello.studentids[0], "VR518342", STUDENTID_MAXLEN);
    strncpy(hello.studentids[1], "VR517272", STUDENTID_MAXLEN);
    strncpy(hello.studentids[2], "VR521121", STUDENTID_MAXLEN);

    if (msgsnd(q_c2s, &hello, sizeof(msg_hello_t) - sizeof(long), 0) == -1) {
        perror("[CLIENT] Errore msgsnd HELLO");
        return EXIT_FAILURE;
    }

    msg_welcome_t welcome;
    if (msgrcv(q_s2c, &welcome, sizeof(msg_welcome_t) - sizeof(long), MSGTYPE_WELCOME, 0) == -1) {
        perror("[CLIENT] Errore msgrcv WELCOME");
        return EXIT_FAILURE;
    }

    printf("[CLIENT] Handshake OK. Staff: %d, Tavoli: %d\n", welcome.staff_n, welcome.tables_n);
    fflush(stdout);

    int sem_id = semget(key_sem, SEM_NSEMS, 0666);
    shm_blackboard_t *shm_board = (shm_blackboard_t*) shmat(shmget(key_board, sizeof(shm_blackboard_t), 0666), NULL, 0);
    shm_diningroom_t *shm_din   = (shm_diningroom_t*) shmat(shmget(key_dining, sizeof(shm_diningroom_t), 0666), NULL, SHM_RDONLY);
    shm_kitchen_t    *shm_kit   = (shm_kitchen_t*) shmat(shmget(key_kitchen, sizeof(shm_kitchen_t), 0666), NULL, SHM_RDONLY);
    shm_cashdesk_t   *shm_cash  = (shm_cashdesk_t*) shmat(shmget(key_cash, sizeof(shm_cashdesk_t), 0666), NULL, SHM_RDONLY);

    if (sem_id == -1 || shm_board == (void*)-1 || shm_din == (void*)-1 ||
        shm_kit == (void*)-1 || shm_cash == (void*)-1) {
        perror("[CLIENT] Errore IPC SHM/SEM");
        return EXIT_FAILURE;
    }

    pthread_t threads[MAX_STAFF];
    worker_args_t args[MAX_STAFF];

    union {
        long mtype;
        msg_instance_t instance;
        msg_instance_done_t done;
        msg_end_t end;
        msg_error_t error;
    } msg;

    while (1) {
        if (msgrcv(q_s2c, &msg, sizeof(msg) - sizeof(long), 0, 0) == -1) {
            if (errno == EINTR) continue;
            break;
        }

        if (msg.mtype == MSGTYPE_INSTANCE) {
            strategy_t active_strategy = (msg.instance.strategy != STRATEGY_NONE) ?
                                         msg.instance.strategy : strategia;

            printf("\n--- INIZIO ISTANZA %d (Velocità: %d, Famiglie: %d) ---\n",
                   msg.instance.instance_id, msg.instance.speed, msg.instance.families_n);
            fflush(stdout);

            lock_blackboard(sem_id);
            shm_board->cook = shm_board->cashier = shm_board->dishwasher = -1;
            for (int t = 0; t < welcome.tables_n && t < MAX_TABLES; t++) {
                shm_board->tables[t].waiter = shm_board->tables[t].cleaner = -1;
            }
            unlock_blackboard(sem_id);

            msg_fatigue_t dummy;
            while (msgrcv(q_fatigue, &dummy, sizeof(msg_fatigue_t) - sizeof(long), 0, IPC_NOWAIT) != -1);

            instance_running = 1;
            for (int i = 0; i < welcome.staff_n; i++) {
                args[i] = (worker_args_t){
                    .id = i,
                    .speed = msg.instance.speed,
                    .strategia = active_strategy,
                    .blackboard = shm_board,
                    .diningroom = shm_din,
                    .kitchen = shm_kit,
                    .cashdesk = shm_cash,
                    .sem_id = sem_id,
                    .fatigue_q = q_fatigue,
                    .info = welcome.staff[i]
                };
                pthread_create(&threads[i], NULL, worker_thread, &args[i]);
            }
        }
        else if (msg.mtype == MSGTYPE_INSTANCE_DONE) {
            instance_running = 0;
            for (int i = 0; i < welcome.staff_n; i++) {
                pthread_join(threads[i], NULL);
            }
            printf("[CLIENT] Fine Istanza %d! Tempo: %.2f s | Score: %s\n",
                   msg.done.instance_id, msg.done.total_families_time, msg.done.average_families_score_review);
            printf("--- ISTANZA %d COMPLETATA ---\n", msg.done.instance_id);
            fflush(stdout);
        }
        else if (msg.mtype == MSGTYPE_ERROR) {
            fprintf(stderr, "[CLIENT] Errore (%d): %s\n", msg.error.code, msg.error.message);
            break;
        }
        else if (msg.mtype == MSGTYPE_END) {
            printf("[CLIENT] Ricevuto MSGTYPE_END. Termino.\n");
            fflush(stdout);
            break;
        }
    }

    shmdt(shm_board);
    shmdt(shm_din);
    shmdt(shm_kit);
    shmdt(shm_cash);

    return EXIT_SUCCESS;
}
