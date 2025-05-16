#include<stdio.h>
#include<mpi.h>

int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);
    int size, rank;
    MPI_Comm_size(MPI_COMM_WORLD, &size);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);

    double tol; int max_iter;
    if (rank == 0) {
        tol = 1e-6;
        max_iter = 1000;
    }

    MPI_Bcast(&tol, 1, MPI_DOUBLE, 0, MPI_COMM_WORLD);
    MPI_Bcast(&max_iter, 1, MPI_INT, 0, MPI_COMM_WORLD);

    if (rank == 1) {
        printf("tol = %lf, max_iter = %d\n", tol, max_iter);
    }

    MPI_Finalize();
    return 0;
}