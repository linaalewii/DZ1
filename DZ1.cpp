#include <boost/thread.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

using namespace std;

class Bank {
public:
    explicit Bank(const vector<double>& initialBalances)
        : balances_(initialBalances),
        accountMutexes_(initialBalances.size()),
        initialTotal_(sumBalances(initialBalances)),
        currentTotal_(sumBalances(initialBalances)) {}

    size_t accountCount() const {
        return balances_.size();
    }

    bool transfer(size_t from, size_t to, double amount) {
        if (from == to || amount <= 0.0 || from >= balances_.size() || to >= balances_.size()) {
            return false;
        }

        size_t first = min(from, to);
        size_t second = max(from, to);

        unique_lock<mutex> lockFirst(accountMutexes_[first]);
        unique_lock<mutex> lockSecond(accountMutexes_[second]);

        if (balances_[from] < amount) {
            return false;
        }

        balances_[from] -= amount;
        balances_[to] += amount;

        
        double before = currentTotal_.load();
        double expected = before;
        while (!currentTotal_.compare_exchange_weak(expected, before)) {
            expected = before;
        }

        return true;
    }

    vector<double> snapshotBalances() const {
        vector<unique_lock<mutex>> locks;
        locks.reserve(accountMutexes_.size());
        for (auto& mtx : accountMutexes_) {
            locks.emplace_back(mtx);
        }
        return balances_;
    }

    double initialTotal() const {
        return initialTotal_;
    }

    double currentTotal() const {
        return currentTotal_.load();
    }

private:
    static double sumBalances(const vector<double>& v) {
        double sum = 0.0;
        for (double x : v) {
            sum += x;
        }
        return sum;
    }

    vector<double> balances_;
    mutable vector<mutex> accountMutexes_;
    const double initialTotal_;
    atomic<double> currentTotal_;
};

class TransactionEngine {
public:
    TransactionEngine(
        Bank& bank,
        size_t threadCount,
        size_t transactionLimit,
        double maxTransferAmount,
        const string& logFilePath)
        : bank_(bank),
        threadCount_(threadCount),
        transactionLimit_(transactionLimit),
        maxTransferAmount_(maxTransferAmount),
        completedTransactions_(0),
        activeWorkers_(0),
        logFile_(logFilePath, ios::out) {
        if (!logFile_.is_open()) {
            throw runtime_error("Cannot open log file: " + logFilePath);
        }
    }

    void run() {
        auto start = chrono::high_resolution_clock::now();

        vector<boost::thread> workers;
        workers.reserve(threadCount_);

        for (size_t i = 0; i < threadCount_; ++i) {
            workers.emplace_back(&TransactionEngine::workerLoop, this, i);
        }

        for (auto& worker : workers) {
            worker.join();
        }

        auto end = chrono::high_resolution_clock::now();
        elapsedMs_ = chrono::duration_cast<chrono::milliseconds>(end - start).count();
    }

    size_t completedTransactions() const {
        return completedTransactions_.load();
    }

    long long elapsedMs() const {
        return elapsedMs_;
    }

private:
    void workerLoop(size_t workerId) {
        mt19937_64 rng(random_device{}() ^ (workerId + 0x9e3779b97f4a7c15ULL));
        uniform_int_distribution<size_t> accountDist(0, bank_.accountCount() - 1);
        uniform_real_distribution<double> amountDist(1.0, maxTransferAmount_);

        while (true) {
            size_t transactionIndex = 0;
            {
                unique_lock<mutex> controlLock(controlMutex_);

                cv_.wait(controlLock, [this]() {
                    return completedTransactions_.load() < transactionLimit_ || activeWorkers_ == 0;
                    });

                if (completedTransactions_.load() >= transactionLimit_) {
                    cv_.notify_all();
                    return;
                }

                ++activeWorkers_;
                transactionIndex = completedTransactions_.load() + 1;
            }

            size_t from = accountDist(rng);
            size_t to = accountDist(rng);
            while (to == from) {
                to = accountDist(rng);
            }

            double amount = amountDist(rng);
            bool ok = bank_.transfer(from, to, amount);

            {
                lock_guard<mutex> logLock(logMutex_);
                logFile_ << nowTimeString()
                    << " | thread=" << workerId
                    << " | tx=" << transactionIndex
                    << " | from=" << from
                    << " | to=" << to
                    << " | amount=" << fixed << setprecision(2) << amount
                    << " | status=" << (ok ? "OK" : "SKIPPED")
                    << '\n';
            }

            {
                unique_lock<mutex> controlLock(controlMutex_);
                if (completedTransactions_.load() < transactionLimit_) {
                    completedTransactions_.fetch_add(1);
                }
                --activeWorkers_;
                cv_.notify_all();
            }
        }
    }

    static string nowTimeString() {
        using namespace chrono;
        auto now = system_clock::now();
        time_t t = system_clock::to_time_t(now);

        tm localTm{};
#ifdef _WIN32
        localtime_s(&localTm, &t);
#else
        localtime_r(&t, &localTm);
#endif

        auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
        ostringstream oss;
        oss << put_time(&localTm, "%Y-%m-%d %H:%M:%S")
            << "." << setw(3) << setfill('0') << ms.count();
        return oss.str();
    }

    Bank& bank_;
    size_t threadCount_;
    size_t transactionLimit_;
    double maxTransferAmount_;

    atomic<size_t> completedTransactions_;
    size_t activeWorkers_;
    long long elapsedMs_ = 0;

    mutable mutex controlMutex_;
    condition_variable cv_;
    mutex logMutex_;
    ofstream logFile_;
};

int main() {
    try {
        const size_t clientCount = 10;
        const size_t workerThreads = 5;
        const size_t transactionCount = 100;
        const double initialBalancePerClient = 1000.0;
        const double maxTransferAmount = 250.0;

        vector<double> initialBalances(clientCount, initialBalancePerClient);
        Bank bank(initialBalances);

        TransactionEngine engine(
            bank,
            workerThreads,
            transactionCount,
            maxTransferAmount,
            "transactions.log");

        engine.run();

        auto finalBalances = bank.snapshotBalances();

        cout << " Bank simulation results \n";
        cout << "Clients: " << clientCount << "\n";
        cout << "Threads: " << workerThreads << "\n";
        cout << "Transactions requested: " << transactionCount << "\n";
        cout << "Transactions completed: " << engine.completedTransactions() << "\n\n";

        cout << "Final balances:\n";
        for (size_t i = 0; i < finalBalances.size(); ++i) {
            cout << "Client " << i
                << ": " << fixed << setprecision(2)
                << finalBalances[i] << "\n";
        }

        cout << "\nInitial total bank balance: " << bank.initialTotal() << "\n";
        cout << "Current total bank balance (atomic): " << bank.currentTotal() << "\n";
        cout << "Execution time: " << engine.elapsedMs() << " ms\n";
        cout << "Transaction log: transactions.log\n";
    }
    catch (const exception& ex) {
        cerr << "Error: " << ex.what() << "\n";
        return 1;
    }

    return 0;
}
