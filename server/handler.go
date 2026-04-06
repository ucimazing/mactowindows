package server

import (
	"archive/zip"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// FileInfo represents metadata for a shared file
type FileInfo struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	Size       int64     `json:"size"`
	MimeType   string    `json:"mimeType"`
	UploadedAt time.Time `json:"uploadedAt"`
	Uploader   string    `json:"uploader"`
}

// chunkPool provides zero-allocation 10MB buffers for chunked uploads
var chunkPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, 10*1024*1024)
		return &buf
	},
}

// Server encapsulates all server state
type Server struct {
	transferDir string
	publicFS    fs.FS
	files       map[string]*FileInfo
	filesMu     sync.RWMutex
	wsHub       *Hub
}

// New creates a new Server instance
func New(transferDir string, publicFS fs.FS) *Server {
	s := &Server{
		transferDir: transferDir,
		publicFS:    publicFS,
		files:       make(map[string]*FileInfo),
		wsHub:       NewHub(),
	}
	// Clear existing cache files from transfer directory on startup
	s.clearExistingFiles()
	go s.wsHub.Run()
	return s
}

// Router returns the configured HTTP handler
func (s *Server) Router() http.Handler {
	mux := http.NewServeMux()

	// API routes
	mux.HandleFunc("/api/upload", s.corsMiddleware(s.handleUpload))
	mux.HandleFunc("/api/upload_raw", s.corsMiddleware(s.handleUploadRaw))
	mux.HandleFunc("/api/upload/init", s.corsMiddleware(s.handleUploadInit))
	mux.HandleFunc("/api/upload/chunk", s.corsMiddleware(s.handleUploadChunk))
	mux.HandleFunc("/api/upload/finalize", s.corsMiddleware(s.handleUploadFinalize))
	mux.HandleFunc("/api/files", s.corsMiddleware(s.handleListFiles))
	mux.HandleFunc("/api/download/folder", s.corsMiddleware(s.handleDownloadFolder))
	mux.HandleFunc("/api/download/", s.corsMiddleware(s.handleDownload))
	mux.HandleFunc("/api/delete/", s.corsMiddleware(s.handleDelete))
	mux.HandleFunc("/api/info", s.corsMiddleware(s.handleServerInfo))
	mux.HandleFunc("/ws", s.handleWebSocket)

	// Static files (embedded)
	fileServer := http.FileServer(http.FS(s.publicFS))
	mux.Handle("/", fileServer)

	return mux
}

// Shutdown cleans up server resources
func (s *Server) Shutdown() {
	s.wsHub.Shutdown()
}

func (s *Server) corsMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Device-Name, X-File-Name, X-File-Size, X-File-ID, X-Chunk-Offset")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		next(w, r)
	}
}

func (s *Server) handleUpload(w http.ResponseWriter, r *http.Request) {
	log.Printf("Received upload request. Method=%s, Content-Type=%s", r.Method, r.Header.Get("Content-Type"))
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	deviceName := r.Header.Get("X-Device-Name")
	if deviceName == "" {
		deviceName = "Unknown Device"
	} else {
		if decodedName, err := url.QueryUnescape(deviceName); err == nil {
			deviceName = decodedName
		}
	}

	reader, err := r.MultipartReader()
	if err != nil {
		log.Printf("MultipartReader error: %v", err)
		http.Error(w, "Failed to parse upload", http.StatusBadRequest)
		return
	}

	var uploaded []*FileInfo

	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Printf("NextPart error: %v", err)
			break
		}

		if part.FormName() == "files" {
			id := uuid.New().String()
			safeName := filepath.Base(part.FileName())

			destPath := filepath.Join(s.transferDir, id+"_"+safeName)
			dest, err := os.Create(destPath)
			if err != nil {
				log.Printf("Failed to create file: %v", err)
				http.Error(w, "Failed to create file", http.StatusInternalServerError)
				return
			}

			// Direct zero-copy stream from network socket to final disk file with 4MB buffer
			buf := make([]byte, 4*1024*1024)
			written, err := io.CopyBuffer(dest, part, buf)
			dest.Close()
			if err != nil {
				log.Printf("io.Copy error: %v", err)
				http.Error(w, "Failed to save file", http.StatusInternalServerError)
				return
			}

			mimeType := part.Header.Get("Content-Type")
			if mimeType == "" || mimeType == "application/octet-stream" {
				ext := filepath.Ext(safeName)
				mimeType = mime.TypeByExtension(ext)
				if mimeType == "" {
					mimeType = "application/octet-stream"
				}
			}

			info := &FileInfo{
				ID:         id,
				Name:       safeName,
				Size:       written,
				MimeType:   mimeType,
				UploadedAt: time.Now(),
				Uploader:   deviceName,
			}

			s.filesMu.Lock()
			s.files[id] = info
			s.filesMu.Unlock()

			uploaded = append(uploaded, info)
		}
	}

	// Notify all connected clients about new files
	for _, f := range uploaded {
		s.wsHub.Broadcast(Message{
			Type: "new_file",
			Data: f,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"files":   uploaded,
	})
}

func (s *Server) handleUploadRaw(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	deviceName := r.Header.Get("X-Device-Name")
	if decodedName, err := url.QueryUnescape(deviceName); err == nil && decodedName != "" {
		deviceName = decodedName
	} else if deviceName == "" {
		deviceName = "Unknown Device"
	}

	fileName := r.Header.Get("X-File-Name")
	if decodedFile, err := url.QueryUnescape(fileName); err == nil && decodedFile != "" {
		fileName = decodedFile
	}
	if fileName == "" {
		fileName = "unnamed_file"
	}

	mimeType := r.Header.Get("Content-Type")

	id := uuid.New().String()
	safeName := filepath.Base(fileName)
	destPath := filepath.Join(s.transferDir, id+"_"+safeName)

	dest, err := os.Create(destPath)
	if err != nil {
		log.Printf("Failed to create file: %v", err)
		http.Error(w, "Failed to create file", http.StatusInternalServerError)
		return
	}

	// Stream with 4MB chunk buffer for maximum IO throughput
	buf := make([]byte, 4*1024*1024)
	written, err := io.CopyBuffer(dest, r.Body, buf)
	dest.Close()
	if err != nil {
		os.Remove(destPath)
		log.Printf("io.CopyBuffer error: %v", err)
		http.Error(w, "Failed to save file", http.StatusInternalServerError)
		return
	}

	if mimeType == "" || mimeType == "application/octet-stream" {
		ext := filepath.Ext(safeName)
		mimeType = mime.TypeByExtension(ext)
		if mimeType == "" {
			mimeType = "application/octet-stream"
		}
	}

	info := &FileInfo{
		ID:         id,
		Name:       fileName,
		Size:       written,
		MimeType:   mimeType,
		UploadedAt: time.Now(),
		Uploader:   deviceName,
	}

	s.filesMu.Lock()
	s.files[id] = info
	s.filesMu.Unlock()

	s.wsHub.Broadcast(Message{
		Type: "new_file",
		Data: info,
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"file":    info,
	})
}

func (s *Server) handleUploadInit(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	sizeStr := r.Header.Get("X-File-Size")
	size, _ := strconv.ParseInt(sizeStr, 10, 64)

	id := uuid.New().String()
	tempPath := filepath.Join(s.transferDir, id+"_temp")

	file, err := os.Create(tempPath)
	if err != nil {
		http.Error(w, "Failed to init file", http.StatusInternalServerError)
		return
	}
	// Pre-allocate space
	file.Truncate(size)
	file.Close()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"id":      id,
	})
}

func (s *Server) handleUploadChunk(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	id := r.Header.Get("X-File-ID")
	if id == "" {
		http.Error(w, "Missing ID", http.StatusBadRequest)
		return
	}

	offsetStr := r.Header.Get("X-Chunk-Offset")
	offset, _ := strconv.ParseInt(offsetStr, 10, 64)

	tempPath := filepath.Join(s.transferDir, id+"_temp")
	file, err := os.OpenFile(tempPath, os.O_WRONLY, 0666)
	if err != nil {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}
	defer file.Close()

	bufPtr := chunkPool.Get().(*[]byte)
	defer chunkPool.Put(bufPtr)
	buf := *bufPtr

	// Read exact bytes into the pooled buffer
	n := 0
	for n < len(buf) {
		read, err := r.Body.Read(buf[n:])
		n += read
		if err == io.EOF {
			break
		}
		if err != nil {
			http.Error(w, "Failed to read chunk", http.StatusInternalServerError)
			return
		}
	}

	// Thread-safe concurrent write at exact offset
	if n > 0 {
		_, err = file.WriteAt(buf[:n], offset)
		if err != nil {
			http.Error(w, "Failed to write chunk", http.StatusInternalServerError)
			return
		}
	}

	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleUploadFinalize(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	id := r.Header.Get("X-File-ID")
	fileName := r.Header.Get("X-File-Name")
	if decodedFile, err := url.QueryUnescape(fileName); err == nil && decodedFile != "" {
		fileName = decodedFile
	}
	if fileName == "" {
		fileName = "unnamed_file"
	}

	deviceName := r.Header.Get("X-Device-Name")
	if decodedName, err := url.QueryUnescape(deviceName); err == nil && decodedName != "" {
		deviceName = decodedName
	} else if deviceName == "" {
		deviceName = "Unknown Device"
	}

	mimeType := r.Header.Get("Content-Type")
	sizeStr := r.Header.Get("X-File-Size")
	size, _ := strconv.ParseInt(sizeStr, 10, 64)

	safeName := filepath.Base(fileName)
	tempPath := filepath.Join(s.transferDir, id+"_temp")
	destPath := filepath.Join(s.transferDir, id+"_"+safeName)

	if err := os.Rename(tempPath, destPath); err != nil {
		http.Error(w, "Failed to finalize file", http.StatusInternalServerError)
		return
	}

	if mimeType == "" || mimeType == "application/octet-stream" {
		mimeType = mime.TypeByExtension(filepath.Ext(safeName))
		if mimeType == "" {
			mimeType = "application/octet-stream"
		}
	}

	info := &FileInfo{
		ID:         id,
		Name:       fileName,
		Size:       size,
		MimeType:   mimeType,
		UploadedAt: time.Now(),
		Uploader:   deviceName,
	}

	s.filesMu.Lock()
	s.files[id] = info
	s.filesMu.Unlock()

	s.wsHub.Broadcast(Message{
		Type: "new_file",
		Data: info,
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"file":    info,
	})
}

func (s *Server) handleListFiles(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	s.filesMu.RLock()
	fileList := make([]*FileInfo, 0, len(s.files))
	for _, f := range s.files {
		fileList = append(fileList, f)
	}
	s.filesMu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(fileList)
}

func (s *Server) handleDownloadFolder(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	folderName := r.URL.Query().Get("name")
	if folderName == "" {
		http.Error(w, "Missing folder name", http.StatusBadRequest)
		return
	}

	// Make sure prefix matches precisely (folderName/)
	folderPrefix := folderName + "/"

	// Send correct ZIP headers to force a download
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=\"%s.zip\"", folderName))

	// Write zip binary data directly to the HTTP response socket efficiently
	zw := zip.NewWriter(w)
	defer zw.Close()

	s.filesMu.RLock()
	defer s.filesMu.RUnlock()

	for _, file := range s.files {
		// If file belongs to this folder
		if strings.HasPrefix(file.Name, folderPrefix) {
			filePath := filepath.Join(s.transferDir, file.ID+"_"+filepath.Base(file.Name))
			
			f, err := os.Open(filePath)
			if err != nil {
				log.Printf("Failed to open file %s for zip: %v", file.Name, err)
				continue
			}

			// Add the exact original relative path inside the zip
			fw, err := zw.Create(file.Name)
			if err != nil {
				f.Close()
				continue
			}

			// Stream bytes straight from OS File Descriptor -> Zip Compressor -> Socket
			io.Copy(fw, f)
			f.Close()
		}
	}
}

func (s *Server) handleDownload(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Extract ID from path: /api/download/{id}
	id := strings.TrimPrefix(r.URL.Path, "/api/download/")
	if id == "" {
		http.Error(w, "File ID required", http.StatusBadRequest)
		return
	}

	s.filesMu.RLock()
	info, exists := s.files[id]
	s.filesMu.RUnlock()

	if !exists {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}

	filePath := filepath.Join(s.transferDir, id+"_"+info.Name)
	file, err := os.Open(filePath)
	if err != nil {
		http.Error(w, "File not found on disk", http.StatusNotFound)
		return
	}
	defer file.Close()

	// Set headers for download
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, info.Name))
	w.Header().Set("Content-Type", info.MimeType)
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	w.Header().Set("Accept-Ranges", "bytes")

	// http.ServeContent handles Range requests automatically
	stat, _ := file.Stat()
	http.ServeContent(w, r, info.Name, stat.ModTime(), file)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != "DELETE" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	id := strings.TrimPrefix(r.URL.Path, "/api/delete/")
	if id == "" {
		http.Error(w, "File ID required", http.StatusBadRequest)
		return
	}

	s.filesMu.Lock()
	info, exists := s.files[id]
	if exists {
		delete(s.files, id)
	}
	s.filesMu.Unlock()

	if !exists {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}

	// Remove from disk
	filePath := filepath.Join(s.transferDir, id+"_"+info.Name)
	os.Remove(filePath)

	// Notify clients
	s.wsHub.Broadcast(Message{
		Type: "file_deleted",
		Data: map[string]string{"id": id},
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{"success": true})
}

func (s *Server) handleServerInfo(w http.ResponseWriter, r *http.Request) {
	ips := GetLocalIPs()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"ips":   ips,
		"port":  8080,
		"files": len(s.files),
	})
}

func (s *Server) clearExistingFiles() {
	os.RemoveAll(s.transferDir)
	os.MkdirAll(s.transferDir, 0755)
}
