clear
tid = 1277;
directories = {'serial', 'red_black_serial', 'red_black_par_2', 'red_black_par_4'};  % Specify your directories as a cell array
legends = {'Serial', 'RB serial', 'RB, p = 2', 'RB, p = 4'};      % Specify corresponding legend labels

% Create figure for midline profile
figure, clf
hold on

% Loop through each directory
for i = 1:length(directories)
    % Construct file path
    file_path = fullfile(directories{i}, sprintf('T_x_y_%06d.dat', tid));
    
    % Read data file
    a = dlmread(file_path);
    
    % Calculate grid size and extract coordinates
    n = sqrt(size(a, 1));
    x = a(1:n:n^2, 1);          % X coordinates
    T = reshape(a(:, 3), [n, n]);
    
    % Extract midline profile (handle both even/odd grid sizes)
    mid_index = round(n/2);
    Tmid = T(:, mid_index);
    
    % Plot profile
    plot(x, Tmid, '-', 'LineWidth', 2)
end

% Format plot
hold off
xlabel('x', 'FontSize', 14)
ylabel('T', 'FontSize', 14)
title(sprintf('Profile along mid-y at t = %06d', tid), 'FontSize', 14)
xlim([-0.05 1.05])
legend(legends, 'FontSize', 14, 'Location', 'best')
grid on

% Save figure
screen2jpeg(sprintf('line_midy_serial_rb_T_%04d.png', tid))