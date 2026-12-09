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

static volatile int istanza_in_corso = 0;

typedef struct {
    int id;
    int idCodaFatica;
    strategy_t strategia;
    shm_blackboard_t *lavagna;
    shm_diningroom_t *sala;
    shm_kitchen_t *cucina;
    shm_cashdesk_t *cassa;
    int idSemaforiLavagna;
    staff_member_t info;
} argomentiImpiegati;

// ---- SINCRONIZZAZIONE LAVAGNA ----

static void bloccaLavagna(int idSemaforiLavagna) {
    struct sembuf op;
    op.sem_num = SEMIDX_BLACKBOARD;
    op.sem_op  = -1;
    op.sem_flg = 0;
    semop(idSemaforiLavagna, &op, 1);
}

static void sbloccaLavagna(int idSemaforiLavagna) {
    struct sembuf op;
    op.sem_num = SEMIDX_BLACKBOARD;
    op.sem_op  = 1;
    op.sem_flg = 0;
    semop(idSemaforiLavagna, &op, 1);
}

void aggiorna_ruolo_lavagna(argomentiImpiegati *imp, role_t ruolo, int tavolo_idx) {
    // Ottimizzazione anti-contesa: se il lavoratore è già in ROLE_NONE e deve restare inattivo,
    // non acquisisce il semaforo, lasciando SEMIDX_BLACKBOARD libero per il server
    if (ruolo == ROLE_NONE) {
        int gia_libero = (imp->lavagna->cook != imp->id &&
                          imp->lavagna->cashier != imp->id &&
                          imp->lavagna->dishwasher != imp->id);
        for (int t = 0; t < imp->lavagna->tables_n && gia_libero; t++) {
            if (imp->lavagna->tables[t].waiter == imp->id ||
                imp->lavagna->tables[t].cleaner == imp->id) {
                gia_libero = 0;
            }
        }
        if (gia_libero) return;
    }

    bloccaLavagna(imp->idSemaforiLavagna);

    // Reset ruoli stazioni comuni per questo lavoratore
    if (imp->lavagna->cook == imp->id)       imp->lavagna->cook = -1;
    if (imp->lavagna->cashier == imp->id)    imp->lavagna->cashier = -1;
    if (imp->lavagna->dishwasher == imp->id) imp->lavagna->dishwasher = -1;

    // Reset ruoli tavoli per questo lavoratore
    for (int t = 0; t < imp->lavagna->tables_n; t++) {
        if (imp->lavagna->tables[t].waiter == imp->id)  imp->lavagna->tables[t].waiter = -1;
        if (imp->lavagna->tables[t].cleaner == imp->id) imp->lavagna->tables[t].cleaner = -1;
    }

    // Impostazione nuovo ruolo
    switch (ruolo) {
        case ROLE_COOK:
            imp->lavagna->cook = imp->id;
            break;
        case ROLE_CASHIER:
            imp->lavagna->cashier = imp->id;
            break;
        case ROLE_DISHWASHER:
            imp->lavagna->dishwasher = imp->id;
            break;
        case ROLE_WAITER:
            if (tavolo_idx >= 0 && tavolo_idx < imp->lavagna->tables_n) {
                imp->lavagna->tables[tavolo_idx].waiter = imp->id;
            }
            break;
        case ROLE_HELPER:
            if (tavolo_idx >= 0 && tavolo_idx < imp->lavagna->tables_n) {
                imp->lavagna->tables[tavolo_idx].cleaner = imp->id;
            }
            break;
        case ROLE_NONE:
        default:
            break;
    }

    sbloccaLavagna(imp->idSemaforiLavagna);
}

// ---- ROUTINE DINAMICA WORKER ----

void* azioniLavoratore(void *arg) {
    argomentiImpiegati *imp = (argomentiImpiegati*) arg;
    long mio_mtype_fatica = (long)(imp->id + 1);
    msg_fatigue_t messFatica;
    level_t livello_fatica = LVL_LOW;

    while (istanza_in_corso) {
        // Lettura non bloccante degli aggiornamenti di fatica del lavoratore
        ssize_t res = msgrcv(imp->idCodaFatica,
                             &messFatica,
                             sizeof(msg_fatigue_t) - sizeof(long),
                             mio_mtype_fatica,
                             IPC_NOWAIT);
        if (res != -1) {
            livello_fatica = messFatica.new_lvl;
        }

        role_t ruolo_scelto = ROLE_NONE;
        int tavolo_target = -1;

        // =========================================================================
        // 1. STRATEGY PROFIT: Massima velocità operativa
        // =========================================================================
        if (imp->strategia == STRATEGY_PROFIT) {
            switch (imp->id) {

                // ID 0 (Martina): Cuoco titolare -> poi pulizia tavoli (Helper HIGH)
                case 0:
                    if (imp->cucina->pending_orders > 0) {
                        ruolo_scelto = ROLE_COOK;
                    } else {
                        for (int t = 0; t < imp->sala->tables_n; t++) {
                            if (imp->sala->tables[t].state == TABLE_FREED && imp->lavagna->tables[t].cleaner == -1) {
                                ruolo_scelto = ROLE_HELPER;
                                tavolo_target = t;
                                break;
                            }
                        }
                    }
                    break;

                // ID 1 (Alessio): Pulizia tavoli prioritaria (turnover) -> poi lavapiatti -> poi aiuto ordini
                case 1:
                    // 1. Prima libera i tavoli sporchi per far entrare subito nuove famiglie (e chiudere l'istanza)
                    for (int t = 0; t < imp->sala->tables_n; t++) {
                        if (imp->sala->tables[t].state == TABLE_FREED && imp->lavagna->tables[t].cleaner == -1) {
                            ruolo_scelto = ROLE_HELPER;
                            tavolo_target = t;
                            break;
                        }
                    }
                    // 2. Se non ci sono tavoli da pulire, lava i piatti sporchi
                    if (ruolo_scelto == ROLE_NONE && imp->cucina->dirty_plates > LVL_NONE) {
                        ruolo_scelto = ROLE_DISHWASHER;
                    }
                    // 3. Se c'è molta affluenza in sala, aiuta a prendere gli ordini
                    if (ruolo_scelto == ROLE_NONE) {
                        for (int t = 0; t < imp->sala->tables_n; t++) {
                            table_t *tavolo = &imp->sala->tables[t];
                            if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_FALSE
                                && tavolo->food_qty == LVL_NONE && imp->lavagna->tables[t].waiter == -1) {
                                ruolo_scelto = ROLE_WAITER;
                                tavolo_target = t;
                                break;
                            }
                        }
                    }
                    break;

                // ID 2 (Zoe): Servizio cibo pronto -> presa ordini -> pulizia tavoli (Helper MED)
                case 2:
                    // 1. Consegna immediata cibo pronto
                    for (int t = 0; t < imp->sala->tables_n; t++) {
                        table_t *tavolo = &imp->sala->tables[t];
                        if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_TRUE
                            && imp->lavagna->tables[t].waiter == -1) {
                            ruolo_scelto = ROLE_WAITER;
                            tavolo_target = t;
                            break;
                        }
                    }
                    // 2. Presa ordini immediata
                    if (ruolo_scelto == ROLE_NONE) {
                        for (int t = 0; t < imp->sala->tables_n; t++) {
                            table_t *tavolo = &imp->sala->tables[t];
                            if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_FALSE
                                && tavolo->food_qty == LVL_NONE && imp->lavagna->tables[t].waiter == -1) {
                                ruolo_scelto = ROLE_WAITER;
                                tavolo_target = t;
                                break;
                            }
                        }
                    }
                    // 3. Se la sala è servita, pulisce i tavoli liberati (garantisce chiusura istanza)
                    if (ruolo_scelto == ROLE_NONE) {
                        for (int t = 0; t < imp->sala->tables_n; t++) {
                            if (imp->sala->tables[t].state == TABLE_FREED && imp->lavagna->tables[t].cleaner == -1) {
                                ruolo_scelto = ROLE_HELPER;
                                tavolo_target = t;
                                break;
                            }
                        }
                    }
                    break;

                // ID 3 (Riccardo): Cassiere unico -> aiuto cucina -> sala -> pulizia tavoli
                case 3:
                default:
                    // 1. Incasso rapido in cassa (Socievolezza HIGH)
                    if (imp->cassa->pending_payments > 0) {
                        ruolo_scelto = ROLE_CASHIER;
                    }
                    // 2. Se si accumulano tanti ordini e Martina è impegnata, dà una mano in cucina
                    else if (imp->cucina->pending_orders > 2 && imp->lavagna->cook == -1) {
                        ruolo_scelto = ROLE_COOK;
                    }
                    // 3. Supporto sala (cibo pronto e presa ordini)
                    else {
                        for (int t = 0; t < imp->sala->tables_n; t++) {
                            table_t *tavolo = &imp->sala->tables[t];
                            if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_TRUE
                                && imp->lavagna->tables[t].waiter == -1) {
                                ruolo_scelto = ROLE_WAITER;
                                tavolo_target = t;
                                break;
                            }
                            if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_FALSE
                                && tavolo->food_qty == LVL_NONE && imp->lavagna->tables[t].waiter == -1) {
                                ruolo_scelto = ROLE_WAITER;
                                tavolo_target = t;
                                break;
                            }
                        }
                    }
                    // 4. Se non c'è altro da fare, pulisce eventuali tavoli rimasti liberati
                    if (ruolo_scelto == ROLE_NONE) {
                        for (int t = 0; t < imp->sala->tables_n; t++) {
                            if (imp->sala->tables[t].state == TABLE_FREED && imp->lavagna->tables[t].cleaner == -1) {
                                ruolo_scelto = ROLE_HELPER;
                                tavolo_target = t;
                                break;
                            }
                        }
                    }
                    break;
            }
        }
        // =========================================================================
        // 2. STRATEGY REPUTATION: Qualità relazionale e gestione fatica
        // =========================================================================
        else if (imp->strategia == STRATEGY_REPUTATION) {
            int troppo_stanco = (livello_fatica >= LVL_HIGH);

            if (!troppo_stanco) {
                switch (imp->id) {
                    // ID 0 (Martina): Cuoca principale + pulizia tavoli
                    case 0:
                        if (imp->cucina->pending_orders > 0) {
                            ruolo_scelto = ROLE_COOK;
                        } else {
                            for (int t = 0; t < imp->sala->tables_n; t++) {
                                if (imp->sala->tables[t].state == TABLE_FREED && imp->lavagna->tables[t].cleaner == -1) {
                                    ruolo_scelto = ROLE_HELPER;
                                    tavolo_target = t;
                                    break;
                                }
                            }
                        }
                        break;

                    // ID 1 (Alessio): Lavapiatti + presa ordini + pulizia tavoli
                    case 1:
                        if (imp->cucina->dirty_plates > LVL_LOW) {
                            ruolo_scelto = ROLE_DISHWASHER;
                        } else {
                            for (int t = 0; t < imp->sala->tables_n; t++) {
                                table_t *tavolo = &imp->sala->tables[t];
                                if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_FALSE
                                    && tavolo->food_qty == LVL_NONE && imp->lavagna->tables[t].waiter == -1) {
                                    ruolo_scelto = ROLE_WAITER;
                                    tavolo_target = t;
                                    break;
                                }
                                if (tavolo->state == TABLE_FREED && imp->lavagna->tables[t].cleaner == -1) {
                                    ruolo_scelto = ROLE_HELPER;
                                    tavolo_target = t;
                                    break;
                                }
                            }
                        }
                        break;

                    // ID 2 (Zoe): Servizio piatti pronti + ordini + pulizia tavoli
                    case 2:
                        for (int t = 0; t < imp->sala->tables_n; t++) {
                            table_t *tavolo = &imp->sala->tables[t];
                            if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_TRUE
                                && imp->lavagna->tables[t].waiter == -1) {
                                ruolo_scelto = ROLE_WAITER;
                                tavolo_target = t;
                                break;
                            }
                        }

                        if (ruolo_scelto == ROLE_NONE) {
                            for (int t = 0; t < imp->sala->tables_n; t++) {
                                table_t *tavolo = &imp->sala->tables[t];
                                if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_FALSE
                                    && tavolo->food_qty == LVL_NONE && imp->lavagna->tables[t].waiter == -1) {
                                    ruolo_scelto = ROLE_WAITER;
                                    tavolo_target = t;
                                    break;
                                }
                                if (tavolo->state == TABLE_FREED && imp->lavagna->tables[t].cleaner == -1) {
                                    ruolo_scelto = ROLE_HELPER;
                                    tavolo_target = t;
                                    break;
                                }
                            }
                        }
                        break;

                    // ID 3 (Riccardo): Cassiere esclusivo + riserva cucina/sala
                    case 3:
                    default:
                        if (imp->cassa->pending_payments > 0) {
                            ruolo_scelto = ROLE_CASHIER;
                        } else if (imp->cucina->pending_orders > 0 && imp->lavagna->cook == -1) {
                            ruolo_scelto = ROLE_COOK;
                        } else {
                            for (int t = 0; t < imp->sala->tables_n; t++) {
                                table_t *tavolo = &imp->sala->tables[t];
                                if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_TRUE
                                    && imp->lavagna->tables[t].waiter == -1) {
                                    ruolo_scelto = ROLE_WAITER;
                                    tavolo_target = t;
                                    break;
                                }
                                if (tavolo->state == TABLE_TAKEN && imp->cucina->food_ready[t] == TR_FALSE
                                    && tavolo->food_qty == LVL_NONE && imp->lavagna->tables[t].waiter == -1) {
                                    ruolo_scelto = ROLE_WAITER;
                                    tavolo_target = t;
                                    break;
                                }
                            }
                        }
                        break;
                }
            } else {
                // RETE DI SICUREZZA ANTI-STALLO (anche se stanchi):
                // 1. Cassa piena
                if (imp->id == 3 && imp->cassa->pending_payments > 0) {
                    ruolo_scelto = ROLE_CASHIER;
                } 
                // 2. Ordini in cucina bloccati
                else if ((imp->id == 0 || imp->id == 3) && imp->cucina->pending_orders > 0 && imp->lavagna->cook == -1) {
                    ruolo_scelto = ROLE_COOK;
                } 
                // 3. Tavoli sporchi (TABLE_FREED): vanno sempre puliti altrimenti il server non termina l'istanza!
                else {
                    for (int t = 0; t < imp->sala->tables_n; t++) {
                        if (imp->sala->tables[t].state == TABLE_FREED && imp->lavagna->tables[t].cleaner == -1) {
                            ruolo_scelto = ROLE_HELPER;
                            tavolo_target = t;
                            break;
                        }
                    }
                }
            }
        }

        if (!istanza_in_corso) break;

        aggiorna_ruolo_lavagna(imp, ruolo_scelto, tavolo_target);
        usleep(10000);
    }

    // Rilascio pulito del ruolo a fine istanza
    aggiorna_ruolo_lavagna(imp, ROLE_NONE, -1);
    pthread_exit(NULL);
}

// ---- MAIN PRINCIPALE ----

int main(int argc, char *argv[]) {
    tr_bool_t has_strategy = TR_TRUE;
    strategy_t strategy = STRATEGY_PROFIT;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--strategy") == 0 && i + 1 < argc) {
            if (strcmp(argv[i + 1], "reputation") == 0) {
                strategy = STRATEGY_REPUTATION;
            }
            i++;
        }
    }

    key_t chiaveClientAServer = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_C2S);
    key_t chiaveServerAClient = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_S2C);
    key_t chiaveCodaFatica    = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_FATIGUE);

    if (chiaveClientAServer == -1 || chiaveServerAClient == -1 || chiaveCodaFatica == -1) {
        perror("Errore ftok code");
        exit(EXIT_FAILURE);
    }

    int idCodaClientAServer = msgget(chiaveClientAServer, 0666);
    int idCodaServerAClient = msgget(chiaveServerAClient, 0666);
    int idCodaFatica        = msgget(chiaveCodaFatica, 0666);

    if (idCodaClientAServer == -1 || idCodaServerAClient == -1 || idCodaFatica == -1) {
        perror("Errore msgget");
        exit(EXIT_FAILURE);
    }

    // 1. Invio Saluto (HELLO)
    msg_hello_t messHello;
    memset(&messHello, 0, sizeof(messHello));
    messHello.mtype = MSGTYPE_HELLO;
    messHello.pid = getpid();
    messHello.has_strategy = has_strategy;
    messHello.strategy = strategy;
    messHello.studentid_n = 3;
    strncpy(messHello.studentids[0], "VR518342", STUDENTID_MAXLEN);
    strncpy(messHello.studentids[1], "VR517272", STUDENTID_MAXLEN);
    strncpy(messHello.studentids[2], "VR521121", STUDENTID_MAXLEN);

    if (msgsnd(idCodaClientAServer, &messHello, sizeof(msg_hello_t) - sizeof(long), 0) == -1) {
        perror("Errore msgsnd HELLO");
        exit(EXIT_FAILURE);
    }

    // 2. Ricezione Benvenuto (WELCOME)
    msg_welcome_t messBenvenuto;
    memset(&messBenvenuto, 0, sizeof(messBenvenuto));
    if (msgrcv(idCodaServerAClient, &messBenvenuto, sizeof(msg_welcome_t) - sizeof(long), MSGTYPE_WELCOME, 0) == -1) {
        perror("Errore msgrcv WELCOME");
        exit(EXIT_FAILURE);
    }

    printf("[CLIENT] Connesso al server. Gruppo: %s | Staff: %d | Tavoli: %d | Verify: %s\n",
           messBenvenuto.group, messBenvenuto.staff_n, messBenvenuto.tables_n,
           messBenvenuto.verify_mode ? "SI" : "NO");
    fflush(stdout);

    // 3. Collegamento alle Memorie Condivise e Semafori
    key_t chiaveLavagna  = ftok(TRATTORIA_FTOK_PATH, PROJ_BLACKBOARD);
    key_t chiaveSala     = ftok(TRATTORIA_FTOK_PATH, PROJ_DININGROOM);
    key_t chiaveCucina   = ftok(TRATTORIA_FTOK_PATH, PROJ_KITCHEN);
    key_t chiaveCassa    = ftok(TRATTORIA_FTOK_PATH, PROJ_CASHDESK);
    key_t chiaveSemafori = ftok(TRATTORIA_FTOK_PATH, PROJ_SEM);

    int idLavagna         = shmget(chiaveLavagna, sizeof(shm_blackboard_t), 0666);
    int idSala            = shmget(chiaveSala, sizeof(shm_diningroom_t), 0666);
    int idCucina          = shmget(chiaveCucina, sizeof(shm_kitchen_t), 0666);
    int idCassa           = shmget(chiaveCassa, sizeof(shm_cashdesk_t), 0666);
    int idSemaforiLavagna = semget(chiaveSemafori, SEM_NSEMS, 0666);

    if (idLavagna == -1 || idSala == -1 || idCucina == -1 || idCassa == -1 || idSemaforiLavagna == -1) {
        perror("Errore shmget/semget");
        exit(EXIT_FAILURE);
    }

    shm_blackboard_t *memoriaLavagna = (shm_blackboard_t*) shmat(idLavagna, NULL, 0);
    shm_diningroom_t *memoriaSala    = (shm_diningroom_t*) shmat(idSala, NULL, SHM_RDONLY);
    shm_kitchen_t    *memoriaCucina  = (shm_kitchen_t*) shmat(idCucina, NULL, SHM_RDONLY);
    shm_cashdesk_t   *memoriaCassa   = (shm_cashdesk_t*) shmat(idCassa, NULL, SHM_RDONLY);

    pthread_t threadStaff[MAX_STAFF];
    argomentiImpiegati argomenti[MAX_STAFF];

    // 4. Ciclo principale eventi dal server basato esclusivamente sui tipi di ipc.h
    union {
        long mtype;
        msg_instance_t instance;
        msg_instance_done_t done;
        msg_end_t end;
        msg_error_t error;
    } msg_in;

    size_t max_payload = sizeof(msg_in) - sizeof(long);

    while (1) {
        if (msgrcv(idCodaServerAClient, &msg_in, max_payload, 0, MSG_NOERROR) == -1) {
            perror("[CLIENT] Coda IPC chiusa o errore msgrcv");
            break;
        }

        if (msg_in.mtype == MSGTYPE_INSTANCE) {
            printf("\n=== INIZIO ISTANZA %d (Velocita': %d, Famiglie: %d) ===\n",
                   msg_in.instance.instance_id, msg_in.instance.speed, msg_in.instance.families_n);
            fflush(stdout);

            istanza_in_corso = 1;

            strategy_t strategiaEffettiva = (messBenvenuto.verify_mode && msg_in.instance.strategy != STRATEGY_NONE) ?
                                             msg_in.instance.strategy : strategy;

            for (int i = 0; i < messBenvenuto.staff_n; i++) {
                argomenti[i].id = i;
                argomenti[i].idCodaFatica = idCodaFatica;
                argomenti[i].strategia = strategiaEffettiva;
                argomenti[i].lavagna = memoriaLavagna;
                argomenti[i].sala = memoriaSala;
                argomenti[i].cucina = memoriaCucina;
                argomenti[i].cassa = memoriaCassa;
                argomenti[i].idSemaforiLavagna = idSemaforiLavagna;
                argomenti[i].info = messBenvenuto.staff[i];

                pthread_create(&threadStaff[i], NULL, azioniLavoratore, &argomenti[i]);
            }
        }
        else if (msg_in.mtype == MSGTYPE_INSTANCE_DONE) {
            printf("\n--- ISTANZA %d COMPLETATA ---\n", msg_in.done.instance_id);
            printf("Tempo totale: %.2f s | Review Score: %s\n",
                   msg_in.done.total_families_time, msg_in.done.average_families_score_review);
            fflush(stdout);

            // Chiusura ordinata dei thread worker (rilasciano i ruoli e non bloccano SEMIDX_BLACKBOARD)
            istanza_in_corso = 0;
            for (int i = 0; i < messBenvenuto.staff_n; i++) {
                pthread_join(threadStaff[i], NULL);
            }
        }
        else if (msg_in.mtype == MSGTYPE_ERROR) {
            fprintf(stderr, "\n[SERVER ERROR %d]: %s\n", msg_in.error.code, msg_in.error.message);
            fflush(stderr);
        }
        else if (msg_in.mtype == MSGTYPE_END) {
            printf("\n=== SIMULAZIONE TERMINATA (reason: %d) ===\n", msg_in.end.reason);
            fflush(stdout);

            if (istanza_in_corso) {
                istanza_in_corso = 0;
                for (int i = 0; i < messBenvenuto.staff_n; i++) {
                    pthread_join(threadStaff[i], NULL);
                }
            }
            break;
        }
    }

    // 5. Detach delle memorie condivise
    shmdt(memoriaLavagna);
    shmdt(memoriaSala);
    shmdt(memoriaCucina);
    shmdt(memoriaCassa);

    return EXIT_SUCCESS;
}
