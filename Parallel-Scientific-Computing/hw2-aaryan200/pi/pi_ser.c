#include<stdio.h>
#include<stdlib.h>
#include<sys/time.h>
#include<math.h>
#include<omp.h>

int main()
{
  int n, i, j, **flag, err, p, chunksize;
  double L, dx, dy, dA, area_cir = 0.0, area_sq, *xg, *yg, pi_err, pi_estimate;
  double xcen, ycen, rad, rad_sq;
  FILE *fid;
  struct timeval tv1, tv2;

  // length and area of circumscribing square
  L = 2.0;  area_sq = L*L;

  // number of grid points
  n = 8192;

  // number of threads
  p = 8;

  omp_set_num_threads(p);

  // chunk size for dynamic scheduling
  chunksize = 4;

  // allocate grid
  xg = (double*) malloc(n*sizeof(double));
  yg = (double*) malloc(n*sizeof(double));

  dx = L/((double) n);
  for (i=0; i<n; i++)
    xg[i] = (i+0.5)*dx;

  dy = L/((double) n);
  for (i=0; i<n; i++)
    yg[i] = (i+0.5)*dy;

  // prepare to compute area of the circle
  dA = dx*dy; // area of one grid element
  xcen = 0.5*L; ycen = 0.5*L; rad = 0.5*L; // define center and radius of the circle
  rad_sq = rad*rad;
  area_cir = 0.0;

  // allocate flag array -- to be used for visualization
  flag = (int**) malloc(n*sizeof(int*));
  for(i=0; i<n; i++)
    flag[i] = (int*) malloc(n*sizeof(int));

  // initialize flag array to 0
  for(i=0; i<n; i++)
   for(j=0; j<n; j++)
     flag[i][j] = 0;

  //err = gettimeofday(&tv1, NULL);

  // Parallelized main loop using openmp
  #pragma omp parallel
  {
    #pragma omp for schedule(dynamic, chunksize) private(j) reduction(+:area_cir)
    for(i=0; i<n; i++)
      for(j=0; j<n; j++)
      {
        double dist_sq = (xg[i]-xcen)*(xg[i]-xcen) + (yg[j]-ycen)*(yg[j]-ycen) ; 
        // check if (xg[i], yg[j]) is inside the circle
        if(dist_sq <= rad_sq)
        {
          area_cir += dA;
          flag[i][j] = 1;
        }
      }
  }

  pi_estimate = 4.0 * area_cir / area_sq;
  pi_err = fabs(M_PI - pi_estimate);
  //printf("%d %e %e %e %e %e %e\n", n, dx, dy, dA, area_cir, area_sq, pi_estimate);

  //err = gettimeofday(&tv2, NULL);
  //long secs = tv2.tv_sec - tv1.tv_sec;
  //long usecs = tv2.tv_usec - tv1.tv_usec;
  //long mtime = ((secs)*1000 + usecs/1000) + 0.5;
  //printf("Elapsed time is %ld millisecs\n",mtime);
    
  printf("\n Estimate of pi with %05d points is %.12e", n, pi_estimate);
  printf("\n Error    in pi with %05d points is %.12e", n, pi_err);

  fid = fopen("xgrid.dat","w");
  for(i=0; i<n; i++)
    fprintf(fid, "%12.5e ", xg[i]);
  fclose(fid);

  fid = fopen("ygrid.dat","w");
  for(j=0; j<n; j++)
    fprintf(fid, "%12.5e ", yg[j]);
  fclose(fid);

  // fid = fopen("flags.dat","w");
  // for(i=0; i<n; i++)
  // {
  //  fprintf(fid, "\n");
  //  for(j=0; j<n; j++)
  //   fprintf(fid, "%d ", flag[i][j]);
  // }
  // fclose(fid);

  // Open "error_n.dat" file in append mode
  fid = fopen("error_n.dat", "a");
  fprintf(fid, "%d %e\n", n, pi_err);
  fclose(fid);

  // Open "error_16_dec.txt" file and write the error in pi_estimate
  fid = fopen("error_16_dec.txt", "w");
  fprintf(fid, "%.16e\n", pi_err);

  printf("\n");

  return 0;
}
