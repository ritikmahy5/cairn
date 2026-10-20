package results

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
)

// Host describes the machine a run executed on. Fields that cannot be
// determined are left empty or zero rather than guessed.
type Host struct {
	OS        string   `json:"os"`
	Arch      string   `json:"arch"`
	CPUModel  string   `json:"cpu_model"`
	Cores     int      `json:"cores"`
	MemoryGB  float64  `json:"memory_gb"`
	NodeNames []string `json:"node_names"`
}

// LocalHost describes the machine this process runs on.
func LocalHost() Host {
	h := Host{OS: runtime.GOOS, Arch: runtime.GOARCH, Cores: runtime.NumCPU(), NodeNames: []string{}}
	if name, err := os.Hostname(); err == nil {
		h.NodeNames = []string{name}
	}
	switch runtime.GOOS {
	case "darwin":
		h.CPUModel = sysctl("machdep.cpu.brand_string")
		if bytes, err := strconv.ParseFloat(sysctl("hw.memsize"), 64); err == nil {
			h.MemoryGB = bytes / (1 << 30)
		}
	case "linux":
		h.CPUModel = procField("/proc/cpuinfo", "model name")
		// MemTotal is reported in kB.
		if kb, err := strconv.ParseFloat(strings.TrimSuffix(procField("/proc/meminfo", "MemTotal"), " kB"), 64); err == nil {
			h.MemoryGB = kb / (1 << 20)
		}
	}
	return h
}

func sysctl(name string) string {
	out, err := exec.Command("sysctl", "-n", name).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// procField returns the value of the first "key: value" line for key.
func procField(path, key string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	s := bufio.NewScanner(bytes.NewReader(data))
	for s.Scan() {
		k, v, ok := strings.Cut(s.Text(), ":")
		if ok && strings.TrimSpace(k) == key {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
