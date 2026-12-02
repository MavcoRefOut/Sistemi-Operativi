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

static volatile int istanza_in_corso = 1;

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
    bloccaLavagna(imp->idSemaforiLavagna);

    if (imp->lavagna->cook == imp->id)       imp->lavagna->cook = -1;
    if (imp->lavagna->cashier == imp->id)    imp->lavagna->cashier = -1;
    if (imp->lavagna->dishwasher == imp->id) imp->lavagna->dishwasher = -1;

    for (int t = 0; t < imp->lavagna->tables_n; t++) {
        if (imp->lavagna->tables[t].waiter == imp->id)  imp->lavagna->tables[t].waiter = -1;
        if (imp->lavagna->tables[t].cleaner == imp->id) imp->lavagna->tables[t].cleaner = -1;
    }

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

    while (istanza_in_corso) {
        role_t ruolo_scelto = ROLE_NONE;
        int tavolo_target = -1;

        if (imp->strategia == STRATEGY_PROFIT) {

            switch (imp->id) {

                // ID 0 (Martina): CUOCO TITOLARE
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

                // ID 1 (Alessio): LAVAPIATTI + PULIZIA TAVOLI
                case 1:
                    if (imp->cucina->dirty_plates > LVL_NONE) {
                        ruolo_scelto = ROLE_DISHWASHER;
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

                // ID 2 (Zoe): SALA (Servizio cibo pronto & Presa ordini immediata)
                case 2:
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
                    break;

                // ID 3 (Riccardo): CASSIERE UNICO + AIUTO SALA
                case 3:
                default:
                    if (imp->cassa->pending_payments > 0) {
                        ruolo_scelto = ROLE_CASHIER;
                    } 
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
                    break;
            }
        }

        if (!istanza_in_corso) break;

        aggiorna_ruolo_lavagna(imp, ruolo_scelto, tavolo_target);
        usleep(10000);
    }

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
        perror("Errore ftok");
        exit(EXIT_FAILURE);
    }

    int idCodaClientAServer = msgget(chiaveClientAServer, 0666);
    int idCodaServerAClient = msgget(chiaveServerAClient, 0666);
    int idCodaFatica        = msgget(chiaveCodaFatica, 0666);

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

    msg_welcome_t messBenvenuto;
    memset(&messBenvenuto, 0, sizeof(messBenvenuto));
    if (msgrcv(idCodaServerAClient, &messBenvenuto, sizeof(msg_welcome_t) - sizeof(long), MSGTYPE_WELCOME, 0) == -1) {
        perror("Errore msgrcv WELCOME");
        exit(EXIT_FAILURE);
    }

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

    shm_blackboard_t *memoriaLavagna = (shm_blackboard_t*) shmat(idLavagna, NULL, 0);
    shm_diningroom_t *memoriaSala    = (shm_diningroom_t*) shmat(idSala, NULL, SHM_RDONLY);
    shm_kitchen_t    *memoriaCucina  = (shm_kitchen_t*) shmat(idCucina, NULL, SHM_RDONLY);
    shm_cashdesk_t   *memoriaCassa   = (shm_cashdesk_t*) shmat(idCassa, NULL, SHM_RDONLY);

    pthread_t threadStaff[MAX_STAFF];
    argomentiImpiegati argomenti[MAX_STAFF];

    typedef union {
        long mtype;
        msg_instance_t instance;
        msg_end_t end;
        msg_instance_done_t done;
    } msg_generico_t;

    msg_generico_t mess;

while (1) {
        // Se msgrcv fallisce (es. perché il server distrugge le code IPC), usciamo puliti
        if (msgrcv(idCodaServerAClient, &mess, sizeof(msg_generico_t) - sizeof(long), 0, 0) == -1) {
            printf("\n[CLIENT] Coda IPC chiusa dal server. Uscita pulita.\n");
            fflush(stdout);
            break;
        }

        if (mess.mtype == MSGTYPE_INSTANCE) {
            printf("\n=== INIZIO ISTANZA %d (Velocita': %d, Famiglie: %d) ===\n",
                   mess.instance.instance_id, mess.instance.speed, mess.instance.families_n);
            fflush(stdout);

            istanza_in_corso = 1;

            strategy_t strategiaEffettiva = (messBenvenuto.verify_mode && mess.instance.strategy != STRATEGY_NONE) ?
                                             mess.instance.strategy : strategy;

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
        else if (mess.mtype == MSGTYPE_INSTANCE_DONE) {
            printf("\n--- ISTANZA %d COMPLETATA ---\n", mess.done.instance_id);
            printf("Tempo totale: %.2f s | Review Score: %s\n",
                   mess.done.total_families_time, mess.done.average_families_score_review);
            fflush(stdout);

            istanza_in_corso = 0;

            // Ar arresto forzato dei thread per interrompere subito pulizie o lavaggi residui
            for (int i = 0; i < messBenvenuto.staff_n; i++) {
                pthread_cancel(threadStaff[i]);
                pthread_join(threadStaff[i], NULL);
            }
            
            printf("[CLIENT] Chiusura automatica a fine istanza.\n");
            fflush(stdout);
            break; // ESCE DAL MAIN E RESTITUISCE IL PROMPT SENZA RESTARE APPESO
        } 
        else if (mess.mtype == MSGTYPE_END) {
            printf("\nRicevuto MSGTYPE_END dal server. Chiusura client.\n");
            fflush(stdout);
            istanza_in_corso = 0;
            for (int i = 0; i < messBenvenuto.staff_n; i++) {
                pthread_cancel(threadStaff[i]);
                pthread_join(threadStaff[i], NULL);
            }
            break;
        }
    }

    shmdt(memoriaLavagna);
    shmdt(memoriaSala);
    shmdt(memoriaCucina);
    shmdt(memoriaCassa);

    return 0;
}
