/*
Aaryan
CO21BTECH11001
Concurrency Control in Transactional Systems - Assignment 2
*/

/*
Implementation of KMVTO scheduling algorithm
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
int n, m, k, totalTrans, consVal, numIters;
double lambda, readOnlyFrac;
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
    map<int, int> read_versions; // Map from item index to version id
    bool aborted;

    Transaction(int id) {
        this->id = id;
        this->aborted = false;
    }
};

class Version {
public:
    int val;
    set<int> readList;

    Version(int val) {
        this->val = val;
    }
};

// Item class
class Item {
    mutex lck;
    
public:
    map<int, Version*> versions; // Map versionId to the Version object

    Item() {
        // Create 0th version with value 0
        versions[0] = new Version(0);
    }

    ~Item () {
        for (auto& [v, vers]: versions) {
            delete vers;
        }
    }

    void lock() {
        lck.lock();
    }

    void unlock() {
        lck.unlock();
    }
};

vector<Item*> db; // Database

class KMVTO {
public:
    atomic<int> ctr; // Counter for transaction id

    KMVTO() {
        ctr.store(1);
    }

    Transaction* begin_trans() {
        int id = ctr.fetch_add(1);

        Transaction* t = new Transaction(id);

        return t;
    }

    void read(Transaction* trans, int item_idx, int &localVal) {

        // If the transaction is already aborted, read garbage value and exit
        if (trans->aborted) {
            localVal = -1;
            return;
        }

        // Acquire the lock for the database item
        db[item_idx]->lock();

        // Find the largest version smaller than or equal to this transaction id
        int v = -1;
        for (auto& [versionId, _]: db[item_idx]->versions) {
            if (versionId <= trans->id) v = versionId;
            else break; // Map has sorted order
        }

        if (v == -1) {
            // Can't find any version smaller than or equal to this transaction id
            // Release the lock
            db[item_idx]->unlock();

            // Flag the transaction as aborted
            trans->aborted = true;

            // Read garbage value
            localVal = -1;

            return;
        }

        // If the item is already present in write set of the transaction, read the value it has written in local
        if (trans->write_set.find(item_idx) != trans->write_set.end()) {
            db[item_idx]->unlock();

            localVal = trans->write_vals[item_idx];

            // Add item to read set of the transaction
            trans->read_set.insert(item_idx);

            return;
        }

        // Read this version and append this transaction in read list of that version
        localVal = db[item_idx]->versions[v]->val;

        db[item_idx]->versions[v]->readList.insert(trans->id);

        // Release the lock
        db[item_idx]->unlock();

        // Add item to read set of the transaction
        trans->read_set.insert(item_idx);

        // Store the version read
        trans->read_versions[item_idx] = v;
    }

    void write(Transaction* trans, int item_idx, int newVal) {
        // If the transaction is already aborted, exit
        if (trans->aborted) return;

        // Add item to write set of the transaction
        trans->write_set.insert(item_idx);

        // Store the new value in the transaction's write
        trans->write_vals[item_idx] = newVal;
    }

    Status tryCommit(Transaction* trans) {
        // If the transaction is already aborted
        if (trans->aborted) {
            // Acquire all the locks in read set
            for (auto& item_idx: trans->read_set) {
                db[item_idx]->lock();
            }

            //remove it from the readList of the versions it read and exit
            for (auto& [item_idx, v]: trans->read_versions) {
                // Check if the version still exists
                if (db[item_idx]->versions.find(v) != db[item_idx]->versions.end()) {
                    db[item_idx]->versions[v]->readList.erase(trans->id);
                }
            }

            // Release the locks for all items in read set
            for (auto& item_idx: trans->read_set) {
                db[item_idx]->unlock();
            }

            return Status::ABORT;
        }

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

        bool abort_flag = false;

        // Begin validation phase
        for (auto& item_idx: trans->write_set) {
            int minVersionId = db[item_idx]->versions.begin()->first;

            // If the new version that will be created is less than minVersionId, then abort this transaction
            if (trans->id < minVersionId) {
                abort_flag = true;
                break;
            }

            for (auto& [versionId, vers]: db[item_idx]->versions) {
                for (auto& t: vers->readList) {
                    // If versionId < transId < t, then abort
                    if ((versionId < trans->id) and (trans->id < t)) {
                        abort_flag = true;
                        break;
                    }
                }
                if (abort_flag) break;
            }
            if (abort_flag) break;
        }

        if (abort_flag) {
            // Remove this transaction from read list of all the versions it read
            for (auto& [item_idx, v]: trans->read_versions) {
                // Check if the version still exists
                if (db[item_idx]->versions.find(v) != db[item_idx]->versions.end()) {
                    db[item_idx]->versions[v]->readList.erase(trans->id);
                }
            }

            // Release the locks for all items in read-write union
            for (auto& item_idx: readWriteUnion) {
                db[item_idx]->unlock();
            }

            return Status::ABORT;
        }

        // Write on the database
        for (auto& [idx, val]: trans->write_vals) {
            int numVersions = db[idx]->versions.size();

            // If the number of versions is equal to k, then remove the smallest version
            if (numVersions == k) {
                auto it = db[idx]->versions.begin();
                delete it->second; // Delete the version object
                db[idx]->versions.erase(it);
            }
            
            // Create a new version
            db[idx]->versions[trans->id] = new Version(val);
        }

        // Release the locks for all items in read-write union
        for (auto& item_idx: readWriteUnion) {
            db[item_idx]->unlock();
        }

        return Status::COMMIT;
    }
};

// Global variables
KMVTO* scheduler = nullptr;
vector<int> threadAbortCount;
vector<long long> threadCommitDelay;

// Thread function for updating the database
void updateMem(int thread_id) {

    int locVal, randInd, randVal;
    double randSleepTime;
    long long commitDelay;

    long long currTimeLocal;

    // Compute the umber of transactions to be executed by this thread
    int quot = totalTrans / n;
    int rem = totalTrans % n;

    int numTrans = (thread_id < rem) ? quot + 1 : quot;

    // Initialize the random number generator with threadId and time as seed
    unsigned seed = static_cast<unsigned>(thread_id) * static_cast<unsigned>(time(nullptr));

    // Initialize the random number generator
    default_random_engine random_number_generator(seed);

    bernoulli_distribution readOnlyDist(readOnlyFrac); // Gives true with probability readOnlyFrac
    uniform_int_distribution<int> unifRand_idx(0, m - 1); // For random index
    uniform_int_distribution<int> unifRand_val(0, consVal - 1); // For random value
    exponential_distribution<double> expRandObj(1.0 / lambda); // For random sleep time

    for (int curTrans = 0; curTrans < numTrans; curTrans++) {
        int locAbortCnt = 0;

        // Choose a value from Bernoulli(readOnlyFrac) to decide whether the transaction is read-only
        bool isReadOnly = readOnlyDist(random_number_generator);

        auto critStartTime = getCurTime(); // Critical section start time

        while (true) {
            Transaction* trans = scheduler->begin_trans();

            for (int i = 0; i < numIters; i++) {
                // get the random item index to be updated
                randInd = unifRand_idx(random_number_generator);

                // Read the value of the item in locVal
                scheduler->read(trans, randInd, locVal);
                currTimeLocal = getCurTime();

                log_mtx.lock();
                logFile << "Thread " << thread_id << " Transaction " << trans->id << " reads from " << randInd << " a value " << locVal << " at time " << currTimeLocal << endl;
                log_mtx.unlock();

                if (!isReadOnly) {
                    // get a random value to be added
                    randVal = unifRand_val(random_number_generator);

                    // Update the local value
                    locVal += randVal;

                    // Write the new value to the item
                    scheduler->write(trans, randInd, locVal);
                    currTimeLocal = getCurTime();

                    log_mtx.lock();
                    logFile << "Thread " << thread_id << " Transaction " << trans->id << " writes to " << randInd << " a value " << locVal << " at time " << currTimeLocal << endl;
                    log_mtx.unlock();
                }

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

    // printf("Average time taken to commit a transaction: %.3lf microseconds\n", avgCommitDelay);
    // printf("Average number of aborts of a transaction before it commits: %.3lf\n", avgAborts);
    printf("%.3lf %.3lf\n", avgCommitDelay, avgAborts);
}

int main() {
    // Read the input file
    ifstream inputFile("KMVTO-input.txt");

    inputFile >> n >> m >> k >> totalTrans >> consVal >> numIters >> lambda >> readOnlyFrac;

    
    inputFile.close();
    
    cout << "n = " << n << ", m = " << m << ", k = " << k << ", totalTrans = " << totalTrans << ", consVal = " << consVal << ", numIters = " << numIters << ", lambda = " << lambda << ", readOnlyFrac = " << readOnlyFrac << endl;

    // lambda should be in milliseconds
    lambda *= 1.0e-3;

    // Open the log file
    logFile.open("KMVTO-log.txt");

    // Initialize the global variables
    db.resize(m, nullptr);
    for (int i = 0; i < m; ++i) {
        db[i] = new Item();
    }

    threadAbortCount.resize(n, 0);
    threadCommitDelay.resize(n, 0LL);

    // Initialize the scheduler
    scheduler = new KMVTO();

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