package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Task struct {
	ID           string `json:"id"`
	Prompt       string `json:"prompt"`
	Status       string `json:"status"`
	UserFeedback string `json:"user_feedback,omitempty"`
}

type StatusResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	DBReady bool   `json:"db_ready"`
	Tasks   int    `json:"tasks_count"`
}

var (
	db      *pgxpool.Pool
	tasksMu sync.Mutex
)

func initDB() error {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return fmt.Errorf("DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return err
	}
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS tasks (
			id TEXT PRIMARY KEY,
			prompt TEXT NOT NULL,
			status TEXT NOT NULL DEFAULT 'pending',
			user_feedback TEXT NOT NULL DEFAULT ''
		)
	`)
	if err != nil {
		pool.Close()
		return err
	}
	db = pool
	return nil
}

func statusHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	dbReady := false
	count := 0
	if db != nil && db.Ping(ctx) == nil {
		dbReady = true
		_ = db.QueryRow(ctx, `SELECT COUNT(*) FROM tasks`).Scan(&count)
	}

	resp := StatusResponse{
		Status:  "healthy",
		Message: "Go HITL Backend Ready!",
		DBReady: dbReady,
		Tasks:   count,
	}
	json.NewEncoder(w).Encode(resp)
}

func taskHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if db == nil {
		http.Error(w, "Database not connected", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if r.Method == http.MethodPost {
		var t Task
		if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if t.ID == "" {
			http.Error(w, "id is required", http.StatusBadRequest)
			return
		}
		t.Status = "pending"

		_, err := db.Exec(ctx, `
			INSERT INTO tasks (id, prompt, status, user_feedback)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (id) DO UPDATE
			SET prompt = EXCLUDED.prompt, status = EXCLUDED.status, user_feedback = EXCLUDED.user_feedback
		`, t.ID, t.Prompt, t.Status, t.UserFeedback)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(t)
		return
	}

	if r.Method == http.MethodGet {
		rows, err := db.Query(ctx, `SELECT id, prompt, status, user_feedback FROM tasks`)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		list := []Task{}
		for rows.Next() {
			var t Task
			if err := rows.Scan(&t.ID, &t.Prompt, &t.Status, &t.UserFeedback); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			list = append(list, t)
		}
		json.NewEncoder(w).Encode(list)
		return
	}

	http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
}

func approveHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if db == nil {
		http.Error(w, "Database not connected", http.StatusServiceUnavailable)
		return
	}

	var req struct {
		ID       string `json:"id"`
		Approved bool   `json:"approved"`
		Feedback string `json:"feedback"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	status := "rejected"
	if req.Approved {
		status = "approved"
	}

	tasksMu.Lock()
	defer tasksMu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	cmdTag, err := db.Exec(ctx, `
		UPDATE tasks SET status = $1, user_feedback = $2 WHERE id = $3
	`, status, req.Feedback, req.ID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if cmdTag.RowsAffected() == 0 {
		http.Error(w, "Task not found", http.StatusNotFound)
		return
	}

	var updated Task
	err = db.QueryRow(ctx, `SELECT id, prompt, status, user_feedback FROM tasks WHERE id = $1`, req.ID).
		Scan(&updated.ID, &updated.Prompt, &updated.Status, &updated.UserFeedback)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	json.NewEncoder(w).Encode(updated)
}

func main() {
	if err := initDB(); err != nil {
		log.Printf("DB warning: %v", err)
	} else {
		defer db.Close()
	}

	http.HandleFunc("/status", statusHandler)
	http.HandleFunc("/tasks", taskHandler)
	http.HandleFunc("/tasks/approve", approveHandler)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}
	fmt.Printf("Starting Go HITL Server on port %s...\n", port)
	if err := http.ListenAndServe("0.0.0.0:"+port, nil); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
