// Run the code using the following command:
// mpicc -o q1 q1.c
// mpirun -np 2 ./q1

#include<stdio.h>
#include<stdlib.h>
#include<math.h>
#include<mpi.h>
#include<time.h>

int main(int argc, char** argv) {
    int num_procs = 2;
    int rank;
    MPI_Init(&argc, &argv);
    MPI_Comm_size(MPI_COMM_WORLD, &num_procs);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    // printf("Hello from rank %d\n", rank);

    double a = 1.0, b = 2.0;

    // Start the timer
    double start_time = MPI_Wtime();

    if (rank == 0) {
        // Send a to process 1
        MPI_Send(&a, 1, MPI_DOUBLE, 1, 0, MPI_COMM_WORLD);
        printf("Process 0 sent a = %lf\n", a);
    }
    else if (rank == 1) {
        // Receive a from process 0
        MPI_Recv(&a, 1, MPI_DOUBLE, 0, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        printf("Process 1 received a = %lf\n", a);
    }

    if (rank == 1) {
        // Send b to process 0
        MPI_Send(&b, 1, MPI_DOUBLE, 0, 0, MPI_COMM_WORLD);
        printf("Process 1 sent b = %lf\n", b);
    }
    else if (rank == 0) {
        // Receive b from process 1
        MPI_Recv(&b, 1, MPI_DOUBLE, 1, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        printf("Process 0 received b = %lf\n", b);
    }

    // Stop the timer
    double end_time = MPI_Wtime();

    if (rank == 0) {
        printf("Time taken: %lf\n", end_time - start_time);
    }

    MPI_Finalize();

    return 0;
}