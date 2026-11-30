package main

import (
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Константи для налаштування обчислювального експерименту
const (
	MaxNumber = 15_000_000 // Верхня межа пошуку простих чисел
	ChunkSize = 100_000    // Розмір блоку задач для Worker Pool
)

// Result зберігає підсумкові дані вимірювань
type Result struct {
	Name        string
	PrimeCount  int64
	PrimeSum    int64
	Duration    time.Duration
	Speedup     float64
	Efficiency  float64
	WorkerCount int
}

// isPrime перевіряє, чи є число простим (оптимізований перебір дільників)
func isPrime(n int) bool {
	if n <= 1 {
		return false
	}
	if n <= 3 {
		return true
	}
	if n%2 == 0 || n%3 == 0 {
		return false
	}
	limit := int(math.Sqrt(float64(n)))
	for i := 5; i <= limit; i += 6 {
		if n%i == 0 || n%(i+2) == 0 {
			return false
		}
	}
	return true
}

// 1. ПОСЛІДОВНА РЕАЛІЗАЦІЯ (Sequential)
func runSequential(max int) (int64, int64, time.Duration) {
	start := time.Now()
	var count int64
	var sum int64

	for i := 2; i <= max; i++ {
		if isPrime(i) {
			count++
			sum += int64(i)
		}
	}

	duration := time.Since(start)
	return count, sum, duration
}

// Структури для Worker Pool
type Job struct {
	Start int
	End   int
}

type PartialResult struct {
	Count int64
	Sum   int64
}

// 2. ПАРАЛЕЛЬНА РЕАЛІЗАЦІЯ: WORKER POOL
func runParallelWorkerPool(max int, numWorkers int) (int64, int64, time.Duration) {
	start := time.Now()

	jobs := make(chan Job, (max/ChunkSize)+1)
	results := make(chan PartialResult, (max/ChunkSize)+1)

	var wg sync.WaitGroup

	// Запуск воркерів (горутин)
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				var localCount int64
				var localSum int64
				for i := job.Start; i <= job.End; i++ {
					if isPrime(i) {
						localCount++
						localSum += int64(i)
					}
				}
				results <- PartialResult{Count: localCount, Sum: localSum}
			}
		}()
	}

	// Генерація задач по чанках
	for startNum := 2; startNum <= max; startNum += ChunkSize {
		endNum := startNum + ChunkSize - 1
		if endNum > max {
			endNum = max
		}
		jobs <- Job{Start: startNum, End: endNum}
	}
	close(jobs)

	// Очікування завершення воркерів та закриття результатів
	go func() {
		wg.Wait()
		close(results)
	}()

	// Агрегація результатів
	var totalCount int64
	var totalSum int64
	for res := range results {
		totalCount += res.Count
		totalSum += res.Sum
	}

	duration := time.Since(start)
	return totalCount, totalSum, duration
}

// 3. ПАРАЛЕЛЬНА РЕАЛІЗАЦІЯ: WAITGROUP + ATOMIC
func runParallelWaitGroup(max int, numWorkers int) (int64, int64, time.Duration) {
	start := time.Now()

	var totalCount int64
	var totalSum int64

	var wg sync.WaitGroup
	chunk := max / numWorkers

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		startNum := 2 + w*chunk
		endNum := startNum + chunk - 1
		if w == numWorkers-1 {
			endNum = max
		}

		go func(s, e int) {
			defer wg.Done()
			var localCount int64
			var localSum int64

			for i := s; i <= e; i++ {
				if isPrime(i) {
					localCount++
					localSum += int64(i)
				}
			}

			atomic.AddInt64(&totalCount, localCount)
			atomic.AddInt64(&totalSum, localSum)
		}(startNum, endNum)
	}

	wg.Wait()
	duration := time.Since(start)
	return totalCount, totalSum, duration
}

func main() {
	numCPU := runtime.NumCPU()
	runtime.GOMAXPROCS(numCPU)

	fmt.Println("=========================================================================")
	fmt.Printf(" ДИСЦИПЛІНА: Паралельні та розподілені обчислення (Завдання №2)\n")
	fmt.Printf(" Студентка: Бардакова С. С., група ПЗПІ-24-2\n")
	fmt.Printf(" Конфігурація тестової системи: Windows 10 x64, Логічних ядер CPU: %d\n", numCPU)
	fmt.Printf(" Параметри тесту: пошук простих чисел у діапазоні від 2 до %d\n", MaxNumber)
	fmt.Println("=========================================================================")
	fmt.Println("Виконання обчислень...")

	// 1. Послідовне виконання
	seqCount, seqSum, seqDuration := runSequential(MaxNumber)
	t1Ms := float64(seqDuration.Milliseconds())

	resSeq := Result{
		Name:        "1. Послідовний (Sequential)",
		PrimeCount:  seqCount,
		PrimeSum:    seqSum,
		Duration:    seqDuration,
		Speedup:     1.0,
		Efficiency:  100.0,
		WorkerCount: 1,
	}

	// 2. Паралельне виконання (Worker Pool)
	wpCount, wpSum, wpDuration := runParallelWorkerPool(MaxNumber, numCPU)
	wpMs := float64(wpDuration.Milliseconds())
	wpSpeedup := t1Ms / wpMs
	wpEff := (wpSpeedup / float64(numCPU)) * 100.0

	resWP := Result{
		Name:        "2. Паралельний (Worker Pool)",
		PrimeCount:  wpCount,
		PrimeSum:    wpSum,
		Duration:    wpDuration,
		Speedup:     wpSpeedup,
		Efficiency:  wpEff,
		WorkerCount: numCPU,
	}

	// 3. Паралельне виконання (WaitGroup + Atomic)
	wgCount, wgSum, wgDuration := runParallelWaitGroup(MaxNumber, numCPU)
	wgMs := float64(wgDuration.Milliseconds())
	wgSpeedup := t1Ms / wgMs
	wgEff := (wgSpeedup / float64(numCPU)) * 100.0

	resWG := Result{
		Name:        "3. Паралельний (sync.Atomic)",
		PrimeCount:  wgCount,
		PrimeSum:    wgSum,
		Duration:    wgDuration,
		Speedup:     wgSpeedup,
		Efficiency:  wgEff,
		WorkerCount: numCPU,
	}

	// Верифікація результатів
	fmt.Println("\nВЕРИФІКАЦІЯ РЕЗУЛЬТАТІВ:")
	if seqCount == wpCount && seqCount == wgCount && seqSum == wpSum && seqSum == wgSum {
		fmt.Println("[УСПІХ] Усі методи повернули абсолютно ідентичні результати!")
	} else {
		fmt.Println("[ПОМИЛКА] Виявлено розбіжність у результатах!")
	}

	// Вивід таблиці результатів
	fmt.Println("\n" + "---------------------------------------------------------------------------------------------------------")
	fmt.Printf("| %-28s | %-8s | %-12s | %-10s | %-12s | %-14s |\n",
		"Режим виконання", "Потоки", "Знайдено", "Час (мс)", "Прискорення", "Ефективність")
	fmt.Println("---------------------------------------------------------------------------------------------------------")

	printRow := func(r Result) {
		fmt.Printf("| %-28s | %-8d | %-12d | %-10.2f | %-12.2f | %-13.2f%% |\n",
			r.Name, r.WorkerCount, r.PrimeCount, float64(r.Duration.Milliseconds()), r.Speedup, r.Efficiency)
	}

	printRow(resSeq)
	printRow(resWP)
	printRow(resWG)
	fmt.Println("---------------------------------------------------------------------------------------------------------")
}