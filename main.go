package main

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrQueueEmpty     = errors.New("queue is empty")
	ErrBadTimeout     = errors.New("bad timeout")
	ErrBadQueuePath   = errors.New("bad queue path")
	ErrWaiterInactive = errors.New("waiter inactive")
)

// Waiter ожидающий ответа клиент
type Waiter struct {
	ch     chan string
	elem   *list.Element
	active bool
}

// Queue очередь сообщений и ожидающих ответа клиентов
type Queue struct {
	messages []string
	Waiters  list.List // FIFO ожидающих GET-клиентов (*Waiter)
}

// Broker брокер очередей сообщений (queueName : Queue)
type Broker struct {
	mu     sync.Mutex
	queues map[string]*Queue
}

// NewBroker инициализация нового брокера сообщений
func NewBroker() *Broker {
	return &Broker{queues: make(map[string]*Queue)}
}

// getQueue получение конкретной очереди сообщений ее названию или ее создание (при отсутствии)
func (b *Broker) getQueue(name string) *Queue {
	queue := b.queues[name]

	if queue == nil {
		queue = &Queue{}
		b.queues[name] = queue
	}

	return queue
}

// Put помещение *message* в очередь *name*
func (b *Broker) Put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.getQueue(name)

	// если есть активные waiters, то сразу отдаем ожидающему, иначе кладем в очередь
	for e := q.Waiters.Front(); e != nil; e = q.Waiters.Front() {
		w := e.Value.(*Waiter)

		q.Waiters.Remove(e)

		if !w.active {
			continue
		}

		w.active = false
		w.ch <- msg

		return
	}

	q.messages = append(q.messages, msg)
}

// Get получение первого сообщения из очереди *name*
func (b *Broker) Get(name string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.getQueue(name)
	if len(q.messages) == 0 {
		return "", ErrQueueEmpty
	}

	msg := q.messages[0]

	q.messages = q.messages[1:]

	return msg, nil
}

// wait добавление ожидающего ответа
func (b *Broker) wait(name string) *Waiter {
	b.mu.Lock()
	defer b.mu.Unlock()

	q := b.getQueue(name)
	w := &Waiter{ch: make(chan string, 1), active: true}

	w.elem = q.Waiters.PushBack(w)

	return w
}

// cancel удаление ожидающего ответа
func (b *Broker) cancel(name string, w *Waiter) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !w.active {
		return ErrWaiterInactive
	}

	q := b.getQueue(name)
	q.Waiters.Remove(w.elem)
	w.active = false

	return nil
}

// validateTimeout валидация таймаута в секунды
func validateTimeout(v string) (time.Duration, error) {
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, ErrBadTimeout
	}

	return time.Duration(n) * time.Second, nil
}

// getQueueName получение имени очереди из запроса
func getQueueName(path string) (string, error) {
	if len(path) < 2 || strings.Contains(path[1:], "/") {
		return "", ErrBadQueuePath
	}

	return path[1:], nil
}

// writeStatus возвращение кода ответа запроса
func writeStatus(w http.ResponseWriter, code int) {
	w.WriteHeader(code)
}

// handlePut обработчик PUT-запросов
func handlePut(w http.ResponseWriter, r *http.Request, b *Broker, queueName string) {
	v := r.URL.Query().Get("v")
	if v == "" {
		writeStatus(w, http.StatusBadRequest)

		return
	}

	b.Put(queueName, v)

	writeStatus(w, http.StatusOK)
}

// handleGet обработчик GET-запросов
func handleGet(w http.ResponseWriter, r *http.Request, b *Broker, queueName string) {
	if msg, err := b.Get(queueName); err == nil {
		_, _ = w.Write([]byte(msg))

		return
	}

	timeoutRaw := r.URL.Query().Get("timeout")
	if timeoutRaw == "" {
		writeStatus(w, http.StatusNotFound)

		return
	}

	timeout, err := validateTimeout(timeoutRaw)
	if err != nil {
		writeStatus(w, http.StatusBadRequest)

		return
	}

	waiter := b.wait(queueName)
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	select {
	case msg := <-waiter.ch:
		_, _ = w.Write([]byte(msg))
	case <-ctx.Done():
		if err := b.cancel(queueName, waiter); err == nil {
			writeStatus(w, http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(<-waiter.ch))
	}
}

// NewHandler инициализация ручек
func NewHandler(b *Broker) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		queueName, err := getQueueName(r.URL.Path)
		if err != nil {
			writeStatus(w, http.StatusNotFound)

			return
		}

		switch r.Method {
		case http.MethodPut:
			handlePut(w, r, b, queueName)

		case http.MethodGet:
			handleGet(w, r, b, queueName)

		default:
			writeStatus(w, http.StatusMethodNotAllowed)
		}
	})

	return mux
}

func main() {
	if len(os.Args) != 2 {
		fmt.Println("[TIP] usage: go run main.go <port>")

		os.Exit(1)
	}

	port := os.Args[1]
	if !strings.HasPrefix(port, ":") {
		port = ":" + port
	}

	fmt.Printf("[SYS] listening and serving on http://127.0.0.1%v\n", port)

	b := NewBroker()
	if err := http.ListenAndServe(port, NewHandler(b)); err != nil {
		fmt.Println(err)

		os.Exit(1)
	}

}
