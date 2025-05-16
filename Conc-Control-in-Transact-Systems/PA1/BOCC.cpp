/***
Concurrency Control in Transactional Systems
Optimistic Protocol
BOCC
Roll No. : CO21BTECH11008
***/

#include <iostream>
#include <fstream>
#include <unistd.h>
#include <thread>
#include <atomic>
#include <vector>
#include <set>
#include <map>
#include <algorithm>
#include <mutex>
#include <random>
#include <chrono>

using namespace std;

// Global Atomic Counter for Transaction IDs
atomic<int> counter_id;

//Global clock 
atomic<int> gClock;

atomic<long> totalCommitDelay(0);
atomic<int> totalAbortCount(0);

//Lock for logfile
mutex FileLock;

ofstream logFile("log_BOCC.txt");

int n, m, numTrans, totTrans, constVal, numIters;
double lambda;

// Global Random Generator
static std::random_device rd; // Seed for randomness
static std::default_random_engine generator(rd()); // Random engine initialized with a true random seed

// Function to get system time in milliseconds
long getSysTime() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// Function to get a random integer in range [0, maxVal]
int getRand(int maxVal) {  
    if (maxVal <= 0) return 0; // Avoid invalid range
    std::uniform_int_distribution<int> distribution(0, maxVal);
    return distribution(generator);
}

// Function to get an exponentially distributed random number
int getExpRand(double lambda) {  
    if (lambda <= 0) return 0; // Avoid invalid lambda
    std::exponential_distribution<double> distribution(1.0 / lambda); 
    return static_cast<int>(std::round(distribution(generator))); 
}

// Structure to store the data item
struct dataItem{
    int value;
    vector<int> WriteList;
    mutex dtLock;
};

vector<dataItem *> shared;

// Transaction Structure
struct transaction {
    int id;                             // Transaction ID
    set<dataItem *> WSet;            // Write Set: Data items to be written
    set<dataItem *> RSet;            // Read Set: Data items read during the transaction
    vector<pair<dataItem *, int>> LocalWrites; // Local writes before commit
    // atomic<int> status;                         // Status: -1 (aborted), 0 (ongoing), 1 (committed)
    int startTime;
    int endTime;
};

map<int, transaction *> transactionPtr;

// Begin a New Transaction
transaction *begin_trans() {
    int id = counter_id.fetch_add(1);  // Get unique ID from atomic counter

    transaction *trans = new transaction;
    transactionPtr[id] = trans;
    trans->id = id;
    // trans->status.store(0);  // Mark as ongoing
    trans->startTime = gClock.fetch_add(1); 

    return trans;
}

// Read a Data Item in a Transaction
void read(transaction *trans, dataItem *x, int &l) {
    x->dtLock.lock();                  // Acquire lock on data item x

    trans->RSet.insert(x);          // Add x to the read set of the transaction
    l = x->value;                      // Read value of x into local variable l

    x->dtLock.unlock();                // Release lock on data item x
}

// Write a Data Item Locally in a Transaction
void write(transaction *trans, dataItem *x, int l) {
    trans->LocalWrites.push_back({x, l});  // Store local write in the transaction's LocalWrites list
    trans->WSet.insert(x);              // Add x to the write set of the transaction
   
    // x->dtLock.lock();                  // Acquire lock on data item x
    // x->WriteList.push_back(trans->id);  // Add transaction ID to x's WriteList
    // x->dtLock.unlock();                // Release lock on data item x
}

// Try to Commit a Transaction (Validation-Write Phase)
bool tryCommit(transaction *trans) {
    bool abort = false;

    for (auto x : trans->RSet) {           // Validate all data items in the read set
        x->dtLock.lock();                  // Acquire lock on data item x
        
        for (int tid : x->WriteList) {     // Check each transaction in WriteList of x
            
            if (transactionPtr[tid]->endTime > trans->startTime) {        
                abort = true;          // Abort if overlapping lifetime exists with committed transactions
                break;
                
            }
        }

        x->dtLock.unlock();                // Release lock on data item x

        if (abort) break;
    }

    if (!abort) {  
        trans->endTime = gClock.fetch_add(1);   // Assign end time from global clock
        
        for (auto [x, val] : trans->LocalWrites) {  
            x->dtLock.lock();
            x->value = val;                 // Write local values to database
            x->WriteList.push_back(trans->id);  // Add transaction ID to x's WriteList
            x->dtLock.unlock();
        }

        // trans->status.store(1);                  // Mark as committed
        return true;
    
    } 
    else {  
        // for (auto x : trans->WSet) {       // Clean up write lists of dataitems on abort
        //     x->dtLock.lock();
        //     auto it = find(x->WriteList.begin(), x->WriteList.end(), trans->id);
        //     if (it != x->WriteList.end()) {
        //         x->WriteList.erase(it);
        //     }
        //     x->dtLock.unlock();
        // }

        // trans->status = -1;               // Mark as aborted
        return false;
    }
}

// Thread Function for Transactions
void updtMem() {
    int abortCnt = 0;   // Tracks the number of aborts per transaction

    // Each thread performs numTrans transactions
    for (int curTrans = 0; curTrans < numTrans; curTrans++) {
        abortCnt = 0;  // Reset abort count for each transaction

        long critStartTime = getSysTime(); // Record critical section start time
        bool status=0;
        do {
            transaction *trans = begin_trans();  // Start a new transaction

            // int randIters = getRand(m); // Random number of iterations to update
            

            for (int i = 0; i < numIters; i++) {
                int id = trans->id;

                // Get random index and value
                int randInd = getRand(m);
                int randVal = getRand(constVal);

                // Read shared value at index randInd into locVal
                int locVal;
                read(trans, shared[randInd], locVal);
                FileLock.lock();
                // logFile << "Thread ID " << this_thread::get_id() << " Transaction " << id 
                //         << " reads from " << randInd << " a value " << locVal 
                //         << " at time " << getSysTime()<<endl;
                logFile << "Thread " << this_thread::get_id() << " Transaction " << trans->id << " reads from " << randInd << " a value " << locVal << " at time " << getSysTime() << endl;
                FileLock.unlock();
                // Update local value
                locVal += randVal;

                // Write updated value locally in the transaction
                write(trans, shared[randInd], locVal);
                FileLock.lock();
                // logFile << "Thread ID " << this_thread::get_id() << " Transaction " << id 
                //         << " writes to " << randInd << " a value " << locVal 
                //         << " at time " << getSysTime()<<endl;
                logFile << "Thread " << this_thread::get_id() << " Transaction " << trans->id << " writes to " << randInd << " a value " << locVal << " at time " << getSysTime() << endl;
                FileLock.unlock();
                // Simulate computation delay with random sleep time
                double randTime = getExpRand(lambda);
                // this_thread::sleep_for(chrono::milliseconds(max(1, static_cast<int>(randTime))));
                usleep(max(1000, static_cast<int>(randTime * 1000)));
            }

            status = tryCommit(trans);  // Attempt to commit the transaction
            FileLock.lock();
            // logFile << "Transaction " << trans->id 
            //         << " tryCommits with result " << status 
            //         << " at time " << getSysTime()<<endl;
            logFile << "Thread " << this_thread::get_id() << " Transaction " << trans->id << " tryCommits with result " << (status ? "COMMIT" : "ABORT") << " at time " << getSysTime() << endl;
            FileLock.unlock();
            if(status != true) abortCnt++;  // Increment abort count if necessary
            
        } while (status != 1);  // Retry transaction until successful commit
        totalAbortCount+=abortCnt;
        long critEndTime = getSysTime();  // Record critical section end time

        // logFile << "Transaction completed with abort count: " << abortCnt
        //         << ", commit delay: " << critEndTime - critStartTime << endl;  // Log statistics for analysis
        totalCommitDelay+=critEndTime - critStartTime;
    }
}

// Main Function
int main() {

    ifstream fin("input.txt");
    fin >> n >> m >> totTrans >> constVal >> lambda >> numIters;
    fin.close();
    cout<<"Input:\n";
    cout<<"n: "<<n<<", m: "<<m<<", totTrans: "<<totTrans<<", constVal: "<<constVal<<", lambda: "<<lambda<<", numIters: "<<numIters<<endl;
    // Initialize shared data items array of size m
    for (int i = 0; i < m; i++) {
        shared.push_back(new dataItem());  // Allocate each dataItem
        dataItem *item = new dataItem();
        if (item == nullptr) {
            cerr << "Memory allocation failed for shared[" << i << "]" << endl;
            exit(1);
        }
        shared.push_back(item);

        shared[i]->value = 0;        // Initialize value
    }
    cout<<"Created Shared Memory\n";


    // Initialize atomic counter for transaction IDs
    counter_id.store(1);
    gClock.store(0);
    cout<<"Starting threads\n";
    // Create n threads to perform transactions
    vector<thread> threads(n);                  // Create n threads to perform transactions
    for (int i = 0; i < n; i++) {
        int remTrans = totTrans % n;
        if(i < remTrans) numTrans = totTrans / n + 1;
        else numTrans = totTrans / n;
        threads[i] = thread(updtMem);
    }

    // Join all threads
    for (int i = 0; i < n; i++) {
        threads[i].join();
    }
    cout<<"Threads joined\n";
    for (int i = 0; i < m; i++) {
        delete shared[i];  // Delete each dataItem
    }
    
    // Log final statistics
    // logFile << "All transactions completed successfully!";
    logFile.close();

    double avgCommitDelay = totalCommitDelay.load() / (double)(n*numTrans);
    double avgAbortCnt = totalAbortCount.load() / (double)(n*numTrans);
    cout<<"Total Transactions: "<<counter_id.load()-1<<endl;
    cout<<"Average Commit Delay: "<< avgCommitDelay <<endl;
    cout<<"Total Commit Delay: "<<totalCommitDelay.load()<<endl;
    cout<<"Average Abort Count: "<<avgAbortCnt<<endl;
    cout<<"Total Abort Count: "<<totalAbortCount.load()<<endl;

    return 0;
}

