package main

import (
    "encoding/json"
    "fmt"
    "net/http"
    "os"
    "sync"
)

type Task struct {
    ID          string `json:"id"`
    Prompt      string `json:"prompt"`
    Status      string `json:"status"` // "pending", "approved", "rejected"
    UserFeedback string `json:"user_feedback,omitempty"`
}

var (
    tasks   = make(map[string]*Task)
    tasksMu sync.RWMutex
)

type StatusResponse struct {
    Status  string `json:"status"`
    Message string `json:"message"`
    HasKey  bool   `json:"has_key"`
    Tasks   int    `json:"tasks_count"`
}

func statusHandler(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "application/json")
    apiKey := os.Getenv("GEMINI_API_KEY")
    tasksMu.RLock()
    count := len(tasks)
    tasksMu.RUnlock()

    resp := StatusResponse{
        Status:  "healthy",
        Message: "Go HITL Backend Ready!",
        HasKey:  apiKey != "",
        Tasks:   count,
    }
    json.NewEncoder(w).Encode(resp)
}

func taskHandler(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "application/json")
    tasksMu.Lock()
    defer tasksMu.Unlock()

    if r.Method == http.MethodPost {
        var t Task
        if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
            http.Error(w, err.Error(), http.StatusBadRequest)
            return
        }
        t.Status = "pending"
        tasks[t.ID] = &t
        json.NewEncoder(w).Encode(t)
        return
    }

    if r.Method == http.MethodGet {
        var list []Task
        for _, t := range tasks {
            list = append(list, *t)
        }
        json.NewEncoder(w).Encode(list)
        return
    }
}

func approveHandler(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "application/json")
    if r.Method != http.MethodPost {
        http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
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

    tasksMu.Lock()
    defer tasksMu.Unlock()
    task, exists := tasks[req.ID]
    if !exists {
        http.Error(w, "Task not found", http.StatusNotFound)
        return
    }

    if req.Approved {
        task.Status = "approved"
    } else {
        task.Status = "rejected"
    }
    task.UserFeedback = req.Feedback
    json.NewEncoder(w).Encode(task)
}

func main() {
    http.HandleFunc("/status", statusHandler)
    http.HandleFunc("/tasks", taskHandler)
    http.HandleFunc("/tasks/approve", approveHandler)
    
    port := "8081"
    fmt.Printf("Starting Go HITL Server on port %s...\n", port)
    err := http.ListenAndServe("0.0.0.0:"+port, nil)
    if err != nil {
        fmt.Printf("Server failed: %s\n", err)
    }
}
