#include <stdio.h>
#include <stdlib.h>
#include <pthread.h> //Para usar hilos
#include <semaphore.h> // Para usar semaforos
#include <unistd.h>
#include <time.h>  //para usar

// Variables Globales
#define Q 2  // Quantum
#define N 5  // Número de procesos

typedef struct {
    int id; //Se le asigna un id 
    int llegada; // Se define su tiempo de llegada
    int duracion; // Se define cuanto dura la tarea
    int restante; // Cuanto tiempo le falta para finalizar 
    int estado;  // 0 = terminado, 1 = listo, 2 = ejecutando, (Se omitio bloqueado ya que no hay espera de entrada)
    pthread_t hilo; // Para guardaar el identificador del hilo Posix que simula la ejecucion de proceso
    pthread_cond_t cond; // Para dormir el proceso y despertarlo cuando el planificador le asigne cpu (permite sincronizar)
    int tiempoInicio; //Guarda el instante en el que el proceso recibe CPU (Se usa para calcular tiempo de respuesta)
    int tiempoFin; // Guarda el tiempo en el que el proceso termina definitivamente (Se usa para calcular tiemo de retorno)
    int primeraEjecucion; // Para saber si el proceso ya fue ejecutado alguna vez. (Registrar tiempo de inicio y calcular tiempo de respuesta).
} Proceso;

// Variables globales compartidas
Proceso procesos[N]; //Arreglo de structura de procesos (Se cambio a global por facilidad)
int tiempoActual = 0; //Para simular un reloj de sistema.
int procesosActivos = N; // Para saber cuantos procesos no han terminado(Condicion de salida de la simulacion)
int cambiosContexto = 0; // Se incrementa cada que, acaba un quantum, termina un proceso, el planificador selecciona otro porceso
                         // Se usa para calcular la sobre carga del planificador. (costo de planificacion).
int simulacionActiva = 1;  // Controlar cuando terminar (evitar ciclo)

// Mecanismos de sincronización
pthread_mutex_t mutexCola; //Protege el acceso a la cola, evita id corruptos, procesos perdidos.(Se usa en: planificador, funcionProceso, simularTiempo)
pthread_mutex_t mutexGlobal;// Proteje variables globales compartidas (tiempoActual, procesosActivos) (Se usa en: simuladorTiempo, funcionProceso, planificador)
sem_t semaforoCPU; // simula la cpu unica
pthread_cond_t condPlanificador; // Despierta al planificador, (Llega un proceso, un proceso termina, se acaba un quantum, finaliza la simulacion)

// Cola estatica
int cola[N]; // Tamaño de la cola
int frente = 0, final = 0;
//Fin Variables Globales

//------------------- Firmas -----------------------
//--------------------------------------------------
void inicializarProcesos(); // Inicializa la informacion del proceso (id, duracion, tiempo de llegada, etc.), tambien encola.
void *simuladorTiempo(void *arg); // Simula un reloj de sistema (incrementa tiempoActual. despierta al planificador cuando llegan procesos, termina la simulacion)
void *funcionProceso(void *arg); // Son los hilos del proceso, son los que se ejecutan, planifican, ejecuta su quantum, se rencola o termina
void *planificador(void *arg); // Decide que proceso entra a la CPU
void calcularMetricas(); // Calcula tiempo de espera, de respuesta, de retorno, uso de cpu, cambios de contexto
void limpiarRecursos(); // Libera mutex, semaforos, variables de condicion. 
void encolar(int id); // agrega procesos a la cola
int desencolar(); // Quita procesos de la cola
int colaVacia(); // Verifica que la cola esta vacia (Para el planificador)
void mostrarCola(); // Solo imprime la cola
//----------------- Fin Firmas ---------------------
//--------------------------------------------------


int main() {
    printf("--- ROUND ROBIN (Quantum=%d) ---\n", Q);
    printf("Procesos: %d\n\n", N);
    
    // Inicializar mecanismos de sincronización
    pthread_mutex_init(&mutexCola, NULL);
    pthread_mutex_init(&mutexGlobal, NULL);
    sem_init(&semaforoCPU, 0, 1);
    pthread_cond_init(&condPlanificador, NULL);
    
    inicializarProcesos();
    
    // Crear hilos de procesos
    pthread_t hilos[N];
    for (int i = 0; i < N; i++) {
        int *arg = malloc(sizeof(int)); //Se crea una copia undependiente para cada hilo, el hilo no se ejecuta inmediatamente
        *arg = procesos[i].id; //Al asignarse a memoria dinamica se evita que se asigne el mismo id 
        pthread_create(&hilos[i], NULL, funcionProceso, arg);
        procesos[i].hilo = hilos[i]; // Se le asigna referencia a su hilo
    }
    
    // Crear planificador
    pthread_t hiloPlanificador;
    pthread_create(&hiloPlanificador, NULL, planificador, NULL);
    
    // Crear simulador de tiempo
    pthread_t hiloTiempo;
    pthread_create(&hiloTiempo, NULL, simuladorTiempo, NULL);
    
    // Esperar finalización del simulador de tiempo
    pthread_join(hiloTiempo, NULL);
    
    // Esperar finalización del planificador
    pthread_join(hiloPlanificador, NULL);
    
    // Esperar finalización de los procesos
    for (int i = 0; i < N; i++) {
        pthread_join(hilos[i], NULL);
    }
    
    // Calcular métricas
    calcularMetricas();
    
    // Limpiar
    limpiarRecursos();
    
    return 0;
}


void inicializarProcesos() {
    int duraciones[N] = {5, 3, 8, 4, 6};
    int llegadas[N]   = {0, 1, 2, 3, 4};

    for (int i = 0; i < N; i++) {
        procesos[i].id = 100 + i;
        procesos[i].llegada = llegadas[i];
        procesos[i].duracion = duraciones[i];
        procesos[i].restante = duraciones[i];
        procesos[i].estado = 1; // listo
        procesos[i].tiempoInicio = -1;
        procesos[i].tiempoFin = -1;
        procesos[i].primeraEjecucion = -1;
        pthread_cond_init(&procesos[i].cond, NULL);

        printf("Proceso P%d: Llegada=%d, Duracion=%d\n", procesos[i].id, procesos[i].llegada, procesos[i].duracion);
    }

    // Encolar procesos que llegan en t = 0
    pthread_mutex_lock(&mutexCola);
    for (int i = 0; i < N; i++) {
        if (procesos[i].llegada == 0) {
            encolar(procesos[i].id);
            procesos[i].tiempoInicio = 0;
            printf("P%d llega al sistema (t=0)\n", procesos[i].id);
        }
    }
    pthread_mutex_unlock(&mutexCola);

    pthread_cond_signal(&condPlanificador);
}

void *simuladorTiempo(void *arg) {
    printf("\n=== Iniciando Round Robin ===\n");
    
    // Simular hasta que todos los procesos terminen
    while (procesosActivos > 0 && simulacionActiva) {
        sleep(1); // Cada unidad de tiempo = 1 segundo
        
        pthread_mutex_lock(&mutexGlobal);
        tiempoActual++; // tiempo simulado, no tiempo real. 
        printf("\n--- Tiempo %d ---\n", tiempoActual);
        
        // Agregar procesos que llegan en este tiempo
        for (int i = 0; i < N; i++) {
            if (procesos[i].llegada == tiempoActual) {
                pthread_mutex_lock(&mutexCola);
                encolar(procesos[i].id);
                procesos[i].tiempoInicio = tiempoActual;
                pthread_mutex_unlock(&mutexCola);
                
                printf("P%d llega al sistema\n", procesos[i].id);
                
                // Despertar al planificador
                pthread_cond_signal(&condPlanificador);
            }
        }
        
        pthread_mutex_lock(&mutexCola);
        mostrarCola();
        pthread_mutex_unlock(&mutexCola);
        
        pthread_mutex_unlock(&mutexGlobal);
        
        // Si ya pasó tiempo suficiente para que todos lleguen, seguir simulando
        if (tiempoActual > 10 && procesosActivos == 0) {
            break;
        }
    }
    
    // Una vez que todos los procesos terminaron, detener simulación
    simulacionActiva = 0;
    
    // Despertar al planificador para que termine
    pthread_cond_signal(&condPlanificador);
    
    printf("\n=== SIMULACION COMPLETADA ===\n");
    return NULL;
}

void *funcionProceso(void *arg) {
    int id = *((int*)arg);
    free(arg);

    Proceso *p = NULL;
    for (int i = 0; i < N; i++) {
        if (procesos[i].id == id) {
            p = &procesos[i];
            break;
        }
    }
    if (!p) return NULL;

    while (tiempoActual < p->llegada && simulacionActiva)
        usleep(100000);

    pthread_mutex_lock(&mutexCola);

    while (p->restante > 0 && simulacionActiva) {

        // ESPERAR HASTA QUE EL PLANIFICADOR LO SELECCIONE
        while (p->estado != 2 && simulacionActiva)
            pthread_cond_wait(&p->cond, &mutexCola);

        if (!simulacionActiva) break;

        pthread_mutex_unlock(&mutexCola);

        sem_wait(&semaforoCPU);

        if (p->primeraEjecucion == -1)
            p->primeraEjecucion = tiempoActual;

        int ejecutar = (p->restante < Q) ? p->restante : Q;

        printf("CPU: P%d ejecuta %d segundos\n", p->id, ejecutar);
        sleep(ejecutar);

        pthread_mutex_lock(&mutexGlobal);
        p->restante -= ejecutar;
        pthread_mutex_unlock(&mutexGlobal);

        cambiosContexto++;

        sem_post(&semaforoCPU);

        pthread_mutex_lock(&mutexCola);

        if (p->restante <= 0) {
            p->estado = 0;
            p->tiempoFin = tiempoActual;

            pthread_mutex_lock(&mutexGlobal);
            procesosActivos--;
            pthread_mutex_unlock(&mutexGlobal);

            printf("CPU: P%d TERMINADO\n", p->id);
        } else {
            p->estado = 1;
            encolar(p->id);
            printf("CPU: P%d reencolado (resta %d)\n", p->id, p->restante);
        }

        pthread_cond_signal(&condPlanificador);
    }

    pthread_mutex_unlock(&mutexCola);
    return NULL;
}

void *planificador(void *arg) {
    printf("Planificador Round Robin iniciado\n");

    while (simulacionActiva) {
        pthread_mutex_lock(&mutexCola);

        while (colaVacia() && simulacionActiva)
            pthread_cond_wait(&condPlanificador, &mutexCola);

        if (!simulacionActiva) {
            pthread_mutex_unlock(&mutexCola);
            break;
        }

        int id = desencolar();

        for (int i = 0; i < N; i++) {
            if (procesos[i].id == id && procesos[i].restante > 0) {
                procesos[i].estado = 2; // EJECUTANDO
                pthread_cond_signal(&procesos[i].cond);
                printf("Planificador: selecciona P%d\n", id);
                break;
            }
        }

        pthread_mutex_unlock(&mutexCola);

        if (procesosActivos <= 0)
            break;
    }

    printf("Planificador finalizado\n");
    return NULL;
}

void calcularMetricas() {
    printf("\n=== METRICAS DE RENDIMIENTO ===\n");
    
    int sumaEspera = 0, sumaRetorno = 0, sumaRespuesta = 0;
    
    for (int i = 0; i < N; i++) {
        // Asegurar que tenemos tiempos válidos
        if (procesos[i].tiempoFin == -1) {
            procesos[i].tiempoFin = tiempoActual;
        }
        if (procesos[i].primeraEjecucion == -1) {
            procesos[i].primeraEjecucion = procesos[i].llegada;
        }
        
        int retorno = procesos[i].tiempoFin - procesos[i].llegada;
        int respuesta = procesos[i].primeraEjecucion - procesos[i].llegada;
        int espera = retorno - procesos[i].duracion;
        
        if (espera < 0) espera = 0;
        if (respuesta < 0) respuesta = 0;
        
        sumaRetorno += retorno;
        sumaRespuesta += respuesta;
        sumaEspera += espera;
        
        printf("P%d: Retorno=%d, Respuesta=%d, Espera=%d\n",
               procesos[i].id, retorno, respuesta, espera);
    }
    
    printf("\n=== RESUMEN ===\n");
    printf("T. espera promedio: %.2f\n", sumaEspera/(float)N);
    printf("T. retorno promedio: %.2f\n", sumaRetorno/(float)N);
    printf("T. respuesta promedio: %.2f\n", sumaRespuesta/(float)N);
    printf("Cambios de contexto: %d\n", cambiosContexto);
    
    if (tiempoActual > 0) {
        int tiempoTotalCPU = 0;
        for (int i = 0; i < N; i++) {
            tiempoTotalCPU += procesos[i].duracion;
        }
        float usoCPU = (tiempoTotalCPU / (float)tiempoActual) * 100;
        printf("Uso de CPU: %.1f%%\n", usoCPU);
    }
}

void limpiarRecursos() {
    pthread_mutex_destroy(&mutexCola);
    pthread_mutex_destroy(&mutexGlobal);
    sem_destroy(&semaforoCPU);
    pthread_cond_destroy(&condPlanificador);
    
    for (int i = 0; i < N; i++) {
        pthread_cond_destroy(&procesos[i].cond);
    }
    
    printf("Recursos limpiados\n");
}

//--------------------------------------------------------
//---------------- Mecanismos de cola --------------------
void encolar(int id) {
    cola[final] = id;
    final = (final + 1) % N;
}

int desencolar() {
    if (frente == final) return -1;
    int id = cola[frente];
    frente = (frente + 1) % N;
    return id;
}

int colaVacia() {
    return frente == final;
}

void mostrarCola() {
    printf("Cola: ");
    for (int i = frente; i != final; i = (i + 1) % N) {
        printf("P%d ", cola[i]);
    }
    printf("\n");
}
//-------------- Fin Mecanismos de cola ------------------
//--------------------------------------------------------
