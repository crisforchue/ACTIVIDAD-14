import multiprocessing as mp
import time
import random


## Worker - actor

def worker_process(worker_id, task_queue, result_queue):
    """
    Trabajador
    """
    while True:
        msg = task_queue.get()  # espera y recibe
        
        if msg == "STOP":
            #termina el proceso
            print(f"[Worker {worker_id}] Finalizado")
            break
        
        elif msg == "error":
            print(f"[Worker {worker_id}] Error simulado")
            raise Exception("Fallo intencional en el actor")
        
        else:
            print(f"[Worker {worker_id}] Procesando: {msg}")
            time.sleep(random.uniform(0.5, 1.5))  #simula tiempo de trabajo
            
            #envia el resultado
            result_queue.put((worker_id, f"Resultado de '{msg}'"))


## Supervisor - actor

class Supervisor:
    def __init__(self, num_workers):
        """
        Inicializa el supervisor
        """
        self.task_queues = {}    # se enviaran tareas
        self.result_queue = mp.Queue()  # los trabajadores llevan el resultado
        self.workers = {}        # guarda los proceso
        
        for i in range(num_workers):
            self._start_worker(i)  # Iniciar cada worker

    def _start_worker(self, worker_id):
        """
        Inializacion de worker

        """
        task_queue = mp.Queue()
        process = mp.Process(target=worker_process, args=(worker_id, task_queue, self.result_queue))
        process.start()
        self.task_queues[worker_id] = task_queue
        self.workers[worker_id] = process
        
        print(f"[Supervisor] Worker {worker_id} iniciado (PID {process.pid})")

    def assign_task(self, worker_id, task):
        """
        Envia la tarea al worker.
        """
        self.task_queues[worker_id].put(task)

    def check_workers(self):
        """
        Revisa el estado de los procesos worker
        """
        for worker_id, process in list(self.workers.items()):
            if not process.is_alive():
                print(f"[Supervisor] ⚠  Worker {worker_id} caido. Reiniciando...")
                self._start_worker(worker_id)

    def collect_results(self):
        """
        Recolecta todos los resultados que han llegado en la cola de resultados
        """
        while not self.result_queue.empty():
            worker_id, result = self.result_queue.get()
            print(f"[Supervisor] Worker {worker_id} devolvio: {result}")

    def stop_all(self):
        """
        Envia mensaje de paro a todos los workers y espera que terminen.
        """
        for worker_id, q in self.task_queues.items():
            q.put("STOP") 
        for p in self.workers.values():
            p.join()   


# Prooceso principal

if __name__ == "__main__":
    sup = Supervisor(num_workers=3)

    # lista de tareas a procesar
    tareas = ["tarea 1", "tarea 2", "error", "tarea 4", "tarea 5"]

    # Asignar tareas a los workers de forma round-robin
    for i, tarea in enumerate(tareas):
        sup.assign_task(i % 3, tarea)

    for _ in range(10):
        sup.check_workers()    # Si el worker muere, reinicia
        sup.collect_results()  # imprimir resultados disponibles
        time.sleep(1)          # Esperar un segundo antes de repetir

    # Finalizar todos los workers
    sup.stop_all()
