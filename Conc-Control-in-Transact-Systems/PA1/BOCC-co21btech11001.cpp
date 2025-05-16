/*
Aaryan
CO21BTECH11001
Concurrency Control in Transactional Systems - Assignment 1
*/

/*
Implementation of BOCC scheduling algorithm
*/

#include <iostream>
#include <fstream>
#include <string>
#include <vector>
#include <algorithm>
#include <map>
#include <set>
#include <iomanip>
#include <ctime>
#include <atomic>
#include <thread>
#include <mutex>
#include <sstream>
#include <random>
#include <unistd.h>
using namespace std;
using namespace std::chrono;
#define MULT 1.0e6

// Enum for COMMIT and ABORT
enum class Status
{
    COMMIT,
    ABORT
};

// Global variables
int n, m, totalTrans, consVal, numIters;
double lambda;
ofstream logFile;
mutex log_mtx;

long long getCurTime() {
    return duration_cast<microseconds>(chrono::high_resolution_clock::now().time_since_epoch()).count();
}

// Transaction class
class Transaction {
public:
    int id;
    set<int> read_set;
    set<int> write_set;
    map<int, int> write_vals; // Map from item index to new value
    long long startTime;
    long long endTime;

    Transaction(int id) {
        this->id = id;
        startTime = getCurTime();
    }
};

// Item class
class Item {
    int val;
    mutex lck;
    
public:
    set<pair<long long, int>> write_list; // Set of {endTime, transId} of the transactions that performed write on the item

    Item() {
        val = 0;
    }

    void lock() {
        lck.lock();
    }

    void unlock() {
        lck.unlock();
    }

    int get_val() {
        return val;
    }

    void set_val(int new_val) {
        val = new_val;
    }
};


vector<Item*> db; // Database

// BOCC class
class BOCC {
private:

    void garbageCollect(set<int>& readWriteUnion) {
        // The transaction has already acquired the locks for all items in read-write union and the activeTransStartTime_mtx lock
        // Remove the transactions whose endTime is less than the minimum startTime of the active transactions

        long long minStartTime = activeTransStartTime.begin()->first;

        for (auto& item_idx: readWriteUnion) {
            vector<pair<long long, int>> toRemove;

            for (auto& t: db[item_idx]->write_list) {
                long long endTime = t.first;
                if (endTime < minStartTime) {
                    toRemove.push_back(t);
                }
            }

            for (auto& t: toRemove) {
                db[item_idx]->write_list.erase(t);
            }
        }
    }

    void cleanup(Transaction* trans, set<int>& readWriteUnion) {
        // Acquire the lock for the active transactions set
        activeTransStartTime_mtx.lock();

        // Garbage collection before terminating the transaction
        garbageCollect(readWriteUnion);

        // Remove itself from the set of active transactions
        activeTransStartTime.erase({trans->startTime, trans->id});

        activeTransStartTime_mtx.unlock();

        // Release the locks
        for (auto& item_idx: readWriteUnion) {
            db[item_idx]->unlock();
        }
    }

public:
    atomic<int> ctr; // Counter for transaction id
    set<pair<long long, int>> activeTransStartTime; // Set of {startTime, transId} of the active transactions
    mutex activeTransStartTime_mtx;

    BOCC() {
        ctr.store(1);
    }

    Transaction* begin_trans() {
        int id = ctr.fetch_add(1);

        Transaction* t = new Transaction(id);

        // Add the transaction to the set of active transactions
        activeTransStartTime_mtx.lock();

        activeTransStartTime.insert({t->startTime, id});

        activeTransStartTime_mtx.unlock();

        return t;
    }

    void read(Transaction* trans, int item_idx, int &localVal) {

        // If the item is already present in write set of the transaction, read the value it has written in local
        if (trans->write_set.find(item_idx) != trans->write_set.end()) {
            localVal = trans->write_vals[item_idx];
            return;
        }

        // Acquire the lock for the database item
        db[item_idx]->lock();

        localVal = db[item_idx]->get_val();

        // Release the lock
        db[item_idx]->unlock();

        // Add item to read set of the transaction
        trans->read_set.insert(item_idx);
    }

    void write(Transaction* trans, int item_idx, int newVal) {
        // Add item to write set of the transaction
        trans->write_set.insert(item_idx);

        // Store the new value in the transaction's write
        trans->write_vals[item_idx] = newVal;
    }

    Status tryCommit(Transaction* trans) {
        set<int> readWriteUnion; // Union of read set and write set of the transaction

        for (auto& item_idx: trans->read_set) {
            readWriteUnion.insert(item_idx);
        }

        for (auto& item_idx: trans->write_set) {
            readWriteUnion.insert(item_idx);
        }

        // Acquire the locks for all items in read-write union
        for (auto& item_idx: readWriteUnion) {
            db[item_idx]->lock();
        }

        // Begin validation phase
        // Iterate through the write list of each item in read set of the transaction
        for (auto& item_idx: trans->read_set) {
            for (auto& t: db[item_idx]->write_list) {
                long long endTime = t.first;
                if (endTime < trans->startTime) {
                    continue;
                }
                else {
                    // RS(tj) ∩ WS(ti) is not null
                    // Abort the transaction

                    cleanup(trans, readWriteUnion);

                    return Status::ABORT;
                }
            }
        }

        // Transaction validated
        trans->endTime = getCurTime();

        // Write on the database
        for (auto& [idx, val]: trans->write_vals) {
            db[idx]->set_val(val);

            // Add the transaction to the write list of the item
            db[idx]->write_list.insert({trans->endTime, trans->id});
        }

        cleanup(trans, readWriteUnion);

        return Status::COMMIT;
    }
};

// Global variables
BOCC* scheduler = nullptr;
vector<int> threadAbortCount;
vector<long long> threadCommitDelay;

// Thread function for updating the database
void updateMem(int thread_id) {

    int randIters, locVal, randInd, randVal;
    double randSleepTime;
    long long commitDelay;

    long long currTimeLocal;

    // Compute the umber of transactions to be executed by this thread
    int quot = totalTrans / n;
    int rem = totalTrans % n;

    int numTrans = (thread_id < rem) ? quot + 1 : quot;

    for (int curTrans = 0; curTrans < numTrans; curTrans++) {
        int locAbortCnt = 0;

        auto critStartTime = getCurTime(); // Critical section start time

        while (true) {
            Transaction* trans = scheduler->begin_trans();

            // Initialize the random number generator with threadId and time as seed
            unsigned seed = static_cast<unsigned>(thread_id) * static_cast<unsigned>(time(nullptr));

            // Initialize the random number generator
            default_random_engine random_number_generator(seed);
            uniform_int_distribution<int> unifRand_idx(0, m - 1); // For random index
            uniform_int_distribution<int> unifRand_val(0, consVal - 1); // For random value
            exponential_distribution<double> expRandObj(1.0 / lambda);

            for (int i = 0; i < numIters; i++) {
                // get the random item index to be updated
                randInd = unifRand_idx(random_number_generator);

                // get a random value to be added
                randVal = unifRand_val(random_number_generator);

                // Read the value of the item in locVal
                scheduler->read(trans, randInd, locVal);
                currTimeLocal = getCurTime();

                log_mtx.lock();
                logFile << "Thread " << thread_id << " Transaction " << trans->id << " reads from " << randInd << " a value " << locVal << " at time " << currTimeLocal << endl;
                log_mtx.unlock();

                // Update the local value
                locVal += randVal;

                // Write the new value to the item
                scheduler->write(trans, randInd, locVal);
                currTimeLocal = getCurTime();

                log_mtx.lock();
                logFile << "Thread " << thread_id << " Transaction " << trans->id << " writes to " << randInd << " a value " << locVal << " at time " << currTimeLocal << endl;
                log_mtx.unlock();

                // Sleep for an exponential random time
                randSleepTime = expRandObj(random_number_generator);
                usleep(randSleepTime * MULT);
            }

            // Try to commit the transaction
            Status status = scheduler->tryCommit(trans);
            currTimeLocal = getCurTime();

            log_mtx.lock();
            logFile << "Thread " << thread_id << " Transaction " << trans->id << " tryCommits with result " << (status == Status::COMMIT ? "COMMIT" : "ABORT") << " at time " << currTimeLocal << endl;
            log_mtx.unlock();

            // Delete the transaction from memory
            delete trans;

            if (status == Status::COMMIT) {
                break;
            } else {
                locAbortCnt++;
            }
        }

        auto critEndTime = getCurTime(); // Critical section end time

        commitDelay = critEndTime - critStartTime;

        threadAbortCount[thread_id] += locAbortCnt;
        threadCommitDelay[thread_id] += commitDelay;
    }
}

void computeStats() {
    // Compute the average time taken to commit a transaction
    long long totalCommitDelay = 0;

    for (int i = 0; i < n; i++) {
        totalCommitDelay += threadCommitDelay[i];
    }

    double avgCommitDelay = (double)totalCommitDelay / (double)totalTrans;

    // Compute the average number of aborts of a transaction before it commits
    int totalAborts = 0;

    for (int i = 0; i < n; i++) {
        totalAborts += threadAbortCount[i];
    }

    double avgAborts = (double)totalAborts / (double)totalTrans;

    printf("Average time taken to commit a transaction: %.3lf microseconds\n", avgCommitDelay);
    printf("Average number of aborts of a transaction before it commits: %.3lf\n", avgAborts);
}

int main() {
    // Read the input file
    ifstream inputFile("BOCC-input.txt");

    inputFile >> n >> m >> totalTrans >> consVal >> numIters >> lambda;

    
    inputFile.close();
    
    cout << "n = " << n << ", m = " << m << ", totalTrans = " << totalTrans << ", consVal = " << consVal << ", numIters = " << numIters << ", lambda = " << lambda << endl;

    // lambda should be in milliseconds
    lambda *= 1.0e-3;

    // Open the log file
    logFile.open("BOCC-log.txt");

    // Initialize the global variables
    db.resize(m, nullptr);
    for (int i = 0; i < m; ++i) {
        db[i] = new Item();
    }

    threadAbortCount.resize(n, 0);
    threadCommitDelay.resize(n, 0LL);

    // Initialize the scheduler
    scheduler = new BOCC();

    // Create n threads
    vector<thread> threads;
    for (int i = 0; i < n; i++) {
        threads.push_back(thread(updateMem, i));
    }

    // Join the threads
    for (int i = 0; i < n; i++) {
        threads[i].join();
    }

    // Compute the statistics
    computeStats();

    delete scheduler;
    logFile.close();

    for (int i = 0; i < m; ++i) {
        delete db[i];
    }

    return 0;
}