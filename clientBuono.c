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

typedef struct {//struct da passare al lavoratore
    int id;//ID del lavoratore
    strategy_t strategia;//Strategia attiva
    shm_blackboard_t *lavagna;// Puntatore alla Lavagna
    shm_diningroom_t *sala;// Puntatore alla Sala 
    shm_kitchen_t *cucina;//Puntatore SHM alla Cucina
    shm_cashdesk_t *cassa;// Puntatore SHM alla Cassa
    int idSemaforiLavagna;//ID del set di semafori per lavagna
    staff_member_t info;//Dati dello staff
} argomentiImpiegati;

void* azioniLavoratore(void *arg){
	int i;
	return (void *)i;
}


int main(int argc, char *argv[]){
	
	//Ottenimento della strategia
    tr_bool_t has_strategy = TR_TRUE;			//dice se la strategia è specificata (IMPOSTATO A TR_TRUE PER default)
    strategy_t strategy = STRATEGY_PROFIT;		//dice la strategia usata (default PROFIT)

    for (int i = 1; i < argc; i++) {
		if (strcmp(argv[i], "--strategy") == 0 && i + 1 < argc) {			//guarda se una strategia viene specificata
			if (strcmp(argv[i + 1], "profit") == 0) {		//dice che la strategia è profitto
				has_strategy = TR_TRUE;
				strategy = STRATEGY_PROFIT;
			} else if (strcmp(argv[i + 1], "reputation") == 0) {		//dice che la strategia è repiutazione
				has_strategy = TR_TRUE;
				strategy = STRATEGY_REPUTATION;
			}
			i++; // salta il valore della strategia
		}
	}
	
	key_t chiaveClientAServer = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_C2S);//coda per inviare messaggi da client a server
    key_t chiaveServerAClient = ftok(TRATTORIA_FTOK_PATH, PROJ_MSG_S2C);//coda per inviare messaggi da server a client
    
    //verifica errore nell'aquisizione delle chiavi
    if (chiaveClientAServer == -1 || chiaveServerAClient == -1) {
        perror("Errore ottenimento chiavi");
        exit(EXIT_FAILURE);
    }
    
    //ottenimento id delle code di messaggio
    int idCodaClientAServer = msgget(chiaveClientAServer, 0666);
    int idCodaServerAClient = msgget(chiaveServerAClient, 0666);

	//verifica errore nell'ottenimento degli id delle code di messaggio
    if (idCodaClientAServer == -1 || idCodaServerAClient == -1) {
        perror("Errore nell'ottenimento delle code di messaggio");
        exit(EXIT_FAILURE);
    }
    
    //creazione messaggio di hello verso il server
	msg_hello_t messHello;
	memset(&messHello, 0, sizeof(messHello)); // Azzeramento della memoria

	//imposto i parametri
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
    
    //roba di debug, da togliere
    printf("Messaggio HELLO inviato con successo!\n");
	fflush(stdout); // Forza la stampa immediata a terminale(togliere?)
    
    //recezione messaggio di benvenuto
	msg_welcome_t messBenvenuto;
	memset(&messBenvenuto, 0, sizeof(messBenvenuto));

	//Attesa di risposta dal server
	if (msgrcv(idCodaServerAClient, &messBenvenuto, sizeof(msg_welcome_t) - sizeof(long), MSGTYPE_WELCOME, 0) == -1) {
		perror("Errore msgrcv WELCOME");
		exit(EXIT_FAILURE);
	}

	//ottenimento chiavi delle memorie condivise
	key_t chiaveLavagna = ftok(TRATTORIA_FTOK_PATH, PROJ_BLACKBOARD);
	key_t chiaveSala    = ftok(TRATTORIA_FTOK_PATH, PROJ_DININGROOM);
	key_t chiaveCucina  = ftok(TRATTORIA_FTOK_PATH, PROJ_KITCHEN);
	key_t chiaveCassa   = ftok(TRATTORIA_FTOK_PATH, PROJ_CASHDESK);
	key_t chiaveSemafori= ftok(TRATTORIA_FTOK_PATH, PROJ_SEM);

	//controllo errori nell'ottenimento delle memorie condivise
	if (chiaveLavagna == -1 || chiaveSala == -1 || chiaveCucina == -1 || chiaveCassa == -1 || chiaveSemafori == -1) {
		perror("Errore fnell'ottenimento di chiavi e semafori");
		exit(EXIT_FAILURE);
	}
	
	//ottenimento degli id delle memorie condivise
	int idLavagna = shmget(chiaveLavagna,sizeof(shm_blackboard_t),0666);
	int idSala = shmget(chiaveSala,sizeof(shm_diningroom_t),0666);
	int idCucina = shmget(chiaveCucina,sizeof(shm_kitchen_t),0666);
	int idCassa = shmget(chiaveCassa,sizeof(shm_cashdesk_t),0666);
	int idSemaforiLavagna = semget(chiaveSemafori, SEM_NSEMS,0666);

	//controllo evenuali errori nell'ottenimento degli id
	if (idLavagna == -1 || idSala == -1 || idCucina == -1 || idCassa == -1 || idSemaforiLavagna == -1) {
		perror("Errore nell'ottenimento degli id di memorie e semafori");
		exit(EXIT_FAILURE);
    }
    
    //collegamento alla lavagna in lettura e scrittura
    shm_blackboard_t *memoriaLavagna = (shm_blackboard_t*) shmat(idLavagna, NULL, 0);

	//collegamento sala, cucina e cassa sono in sola lettura
	shm_diningroom_t *memoriaSala = (shm_diningroom_t*)shmat(idSala,NULL,SHM_RDONLY);
	shm_kitchen_t *memoriaCucina = (shm_kitchen_t*)shmat(idCucina,NULL,SHM_RDONLY);
	shm_cashdesk_t *memoriaCassa = (shm_cashdesk_t*)shmat(idCassa,NULL,SHM_RDONLY);

	//controllo di eventuali errori nel collegamento
	if (memoriaLavagna == (void*)-1 || memoriaSala == (void*)-1 || memoriaCucina == (void*)-1 || memoriaCassa == (void*)-1) {
		perror("Errore shmat durante il collegamento alle memorie condivise");
		exit(EXIT_FAILURE);
	}
	
	//messaggio che verrà usato per ricevere
	msg_instance_t messIstanza;
	pthread_t threadStaff[MAX_STAFF];
	argomentiImpiegati argomentiImpiegati[MAX_STAFF];
	
	while(1){
		//ricezione dei messaggi del server
		if (msgrcv(idCodaServerAClient, &messIstanza, sizeof(msg_instance_t) - sizeof(long), 0, 0) == -1) {
			perror("Errore msgrcv messaggi principali");
			exit(EXIT_FAILURE);
		}
		
		if (messIstanza.mtype == MSGTYPE_INSTANCE) {
			printf("\n=== INIZIO ISTANZA %d (Velocita': %d, Famiglie: %d) ===\n",
				   messIstanza.instance_id,
				   messIstanza.speed,
				   messIstanza.families_n);
			fflush(stdout);

			//rendere umana
			strategy_t strategiaEffettiva = (messBenvenuto.verify_mode && messIstanza.strategy != STRATEGY_NONE) ?
											 messIstanza.strategy : strategy;

			// Creazione dei thread per lo staff
			for (int i = 0; i < messBenvenuto.staff_n; i++){
				argomentiImpiegati[i].id = i;
				argomentiImpiegati[i].strategia = strategiaEffettiva;
				argomentiImpiegati[i].lavagna = memoriaLavagna;
				argomentiImpiegati[i].sala = memoriaSala;
				argomentiImpiegati[i].cucina = memoriaCucina;
				argomentiImpiegati[i].cassa = memoriaCassa;
				argomentiImpiegati[i].idSemaforiLavagna = idSemaforiLavagna;
				argomentiImpiegati[i].info = messBenvenuto.staff[i];

				if(pthread_create(&threadStaff[i], NULL, azioniLavoratore, &argomentiImpiegati[i]) != 0) {
					perror("Errore creazione thread lavoratore");
					exit(EXIT_FAILURE);
				}
			}
		}
		// 2. FINE ISTANZA CORRENTE
		else if (messIstanza.mtype == MSGTYPE_INSTANCE_DONE) {
			msg_instance_done_t *messFineIstanza = (msg_instance_done_t*) &messIstanza;
			
			printf("\n--- ISTANZA %d COMPLETATA ---\n", messFineIstanza->instance_id);
			printf("Tempo totale famiglie: %.2f s | Score recensioni: %s\n",
				   messFineIstanza->total_families_time,
				   messFineIstanza->average_families_score_review);
			fflush(stdout);

			// Arresto attivo dei thread lavoratore tramite pthread_cancel
			for (int i = 0; i < messBenvenuto.staff_n; i++) {
				pthread_cancel(threadStaff[i]);
				pthread_join(threadStaff[i], NULL);
			}
		}
		// 3. FINE SIMULAZIONE GLOBALE
		else if (messIstanza.mtype == MSGTYPE_END) {
			printf("\nRicevuto MSGTYPE_END dal server. Chiusura del client.\n");
			fflush(stdout);
			break;
		}
		
		
		
	}

	shmdt(memoriaLavagna);
	shmdt(memoriaSala);
	shmdt(memoriaCucina);
	shmdt(memoriaCassa);
	fflush(stdout);
	return 0;
}
