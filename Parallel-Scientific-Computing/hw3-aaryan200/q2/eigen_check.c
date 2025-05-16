#include<stdio.h>
#include<stdlib.h>
#include<math.h>
#include<stdbool.h>
#include<mpi.h>
#define EPS 1e-6

bool is_close(double a, double b) {
    return fabs(a - b) < EPS;
}

// Read a vector file
void read_vec_file(int n, int vec_num, double* vec) {
    char vec_file_name[100];
    sprintf(vec_file_name, "inputfiles/vec_%06d_%06d.in", n, vec_num);
    FILE *vec_file = fopen(vec_file_name, "r");

    if (vec_file == NULL) {
        perror("Error opening vector file");
        exit(1);
    }

    for(int j = 0; j < n; j++) {
        fscanf(vec_file, "%lf,", &vec[j]);
    }
    fclose(vec_file);
}

void check_eigval(double** partial_mat, double* vec, int n, int num_rows, int vec_num, int rank) {
    int i, j, global_row_idx;
    bool eig_val_set = false; // To track if eig_val is set
    double lambda = 0.0, sum, lambda_max, lambda_min, curr_lambda;

    for (i = 0; i < num_rows; i++) {
        // Multiply this row with vec
        sum = 0.0;
        for (j = 0; j < n; j++) {
            sum += partial_mat[i][j] * vec[j];
        }

        global_row_idx = rank*num_rows + i;

        if (is_close(vec[global_row_idx], 0.0)) {
            // Edge case when vec[i] is 0
            if (!is_close(sum, 0.0)) {
                // This means vec is not an eigenvector
                // Set lambda to be infinity so that lambda_max and lambda_min are not close
                eig_val_set = true;
                lambda = INFINITY;
                break;
            }
        }
        else {
            curr_lambda = sum / vec[global_row_idx];
            if (!eig_val_set) {
                lambda = curr_lambda;
                eig_val_set = true;
            }
            else if (!is_close(lambda, curr_lambda)) {
                // This means vec is not an eigenvector
                // Set lambda to be infinity so that lambda_max and lambda_min are not close
                lambda = INFINITY;
                break;
            }
        }
    }

    // Take the minimum and maximum of lambda across all processes where eig_val_set is true
    // If minimum and maximum are not close, then vec is not an eigenvector
    if (!eig_val_set) {
        // Set lambda to -inf, so that this process does not affect the min and max
        lambda = -INFINITY;
    }

    MPI_Reduce(&lambda, &lambda_max, 1, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);

    if (!eig_val_set) {
        // Set lambda to +inf so that this process does not affect the min and max
        lambda = INFINITY;
    }

    MPI_Reduce(&lambda, &lambda_min, 1, MPI_DOUBLE, MPI_MIN, 0, MPI_COMM_WORLD);

    if (rank == 0) {
        if (!isinf(lambda_min) && !isinf(lambda_max) && is_close(lambda_min, lambda_max)) {
            printf("vec_%06d_%06d.in : Yes : %lf\n", n, vec_num, lambda_max);
        }
        else {
            printf("vec_%06d_%06d.in : Not an eigenvector\n", n, vec_num);
        }
    }
    return;
}

int main(int argc, char *argv[])
{
    int rank, size, n, num_vecs, i, j, n_rows;
    double dummy;
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    n = 80;
    num_vecs = 4;

    if (n % size != 0) {
        if (rank == 0) {
            printf("n must be divisible by the number of processes\n");
        }
        MPI_Finalize();
        return 1;
    }

    n_rows = n / size; // Number of rows per process

    // Read matrix from inputfiles/mat_{nnnnnn}.in
    char matrix_file_name[100];
    sprintf(matrix_file_name, "inputfiles/mat_%06d.in", n);
    FILE *matrix_file = fopen(matrix_file_name, "r");

    if (matrix_file == NULL) {
        perror("Error opening matrix file");
        return 1;
    }

    double** matrix = (double**)malloc(n_rows * sizeof(double*));
    for(i = 0; i < n_rows; i++) {
        matrix[i] = (double*)malloc(n * sizeof(double));
    }

    double** vecs = (double**)malloc(num_vecs * sizeof(double*));
    for(i = 0; i < num_vecs; i++) {
        vecs[i] = (double*)malloc(n * sizeof(double));
    }

    // Read rows [rank*n_rows, (rank+1)*n_rows) from matrix_file
    // Skip the first rank*n_rows - 1 rows
    for(i = 0; i < rank*n_rows; i++) {
        for(j = 0; j < n; j++) {
            fscanf(matrix_file, "%lf,", &dummy); // Read and discard
        }
    }

    // Read the next n_rows rows
    for(i = 0; i < n_rows; i++) {
        for(j = 0; j < n; j++) {
            fscanf(matrix_file, "%lf,", &matrix[i][j]);
        }
    }
    fclose(matrix_file);

    // Read vec files
    for (i = 0; i < num_vecs; i++) {
        read_vec_file(n, i+1, vecs[i]);
    }

    if (rank == 0) printf("Input files read successfully\n");

    for (i = 0; i < num_vecs; i++) {
        check_eigval(matrix, vecs[i], n, n_rows, i+1, rank);
    }

    for (i = 0; i < n_rows; i++) free(matrix[i]);
    free(matrix);
    for(i = 0; i < num_vecs; i++) {
        free(vecs[i]);
    }
    free(vecs);

    MPI_Finalize();
    return 0;
}