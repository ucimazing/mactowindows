# ⚡ Flash Transfer

A blazing-fast, cross-platform file sharing system engineered in Go to completely saturate Gigabit LAN connections. Capable of syncing massive payloads concurrently with zero-copy processing.

## 🚀 How to Run on Windows

To run Flash Transfer directly from GitHub onto any Windows PC, follow these exact steps:

### 1. Prerequisites (Install Go)
You need to install the Go compiler to turn this code into an executable. 
- Download Go for Windows: [https://go.dev/dl/](https://go.dev/dl/)
- Run the installer and click Next until it finishes.

### 2. Download the Code
Open your Windows **Command Prompt** or **PowerShell** and run:
```cmd
git clone https://github.com/ucimazing/mactowindows.git
cd mactowindows
```

### 3. Build & Run
Run these commands to instantly compile and run it:
```cmd
go build -o flash-transfer.exe .
flash-transfer.exe
```

That's it! It will launch precisely like it did on your Mac, outputting an IP address like `http://192.168.0.x:8080` along with a QR code. Open that link on ANY device touching your Wi-Fi, and transfer files natively back and forth to Windows at Maximum Gigabit speeds!
