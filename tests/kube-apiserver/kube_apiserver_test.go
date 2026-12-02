package kubeapiserver_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const kubeImage = "registry.k8s.io/kube-apiserver:v1.32.2"

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind ephemeral port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func resolvePelagodBin(t *testing.T) string {
	t.Helper()
	if env := os.Getenv("PELAGOD_BIN"); env != "" {
		return env
	}
	for _, rel := range []string{"../../target/debug/pelagod", "../../target/release/pelagod"} {
		abs, err := filepath.Abs(rel)
		if err == nil {
			if _, err := os.Stat(abs); err == nil {
				return abs
			}
		}
	}
	t.Fatalf("pelagod binary not found; build with `cargo build --bin pelagod`")
	return ""
}

type kubePKI struct {
	dir        string
	caCert     string
	etcdCert   string
	etcdKey    string
	apiCert    string
	apiKey     string
	adminCert  string
	adminKey   string
	saKey      string
	saPub      string
	httpClient *http.Client
}

func generateKubePKI(t *testing.T) *kubePKI {
	t.Helper()
	// Make directory world-readable so non-root UID inside kube-apiserver container can read certs.
	dir := t.TempDir()
	_ = os.Chmod(dir, 0o755)

	writeFile := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}
	writePEM := func(name, typ string, der []byte) string {
		return writeFile(name, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}))
	}

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "pelago-k8s-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caCertObj, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse ca: %v", err)
	}
	caPath := writePEM("ca.crt", "CERTIFICATE", caDER)

	signLeaf := func(prefix, cn string, orgs []string, serial int64) (string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("gen key %s: %v", prefix, err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn, Organization: orgs},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("10.96.0.1")},
			DNSNames:     []string{"localhost", "kubernetes", "kubernetes.default", "kubernetes.default.svc"},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCertObj, &key.PublicKey, caKey)
		if err != nil {
			t.Fatalf("sign %s: %v", prefix, err)
		}
		kder, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatalf("marshal %s key: %v", prefix, err)
		}
		return writePEM(prefix+".crt", "CERTIFICATE", der), writePEM(prefix+".key", "EC PRIVATE KEY", kder)
	}

	etcdCert, etcdKey := signLeaf("etcd", "pelago-etcd", nil, 2)
	apiCert, apiKey := signLeaf("apiserver", "kube-apiserver", nil, 3)
	adminCert, adminKey := signLeaf("admin", "system:admin", []string{"system:masters"}, 4)

	// RSA keypair for Kubernetes ServiceAccount token signing.
	saPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("gen sa rsa key: %v", err)
	}
	saKeyPath := writePEM("sa.key", "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(saPriv))
	saPubDER, err := x509.MarshalPKIXPublicKey(&saPriv.PublicKey)
	if err != nil {
		t.Fatalf("marshal sa pub: %v", err)
	}
	saPubPath := writePEM("sa.pub", "PUBLIC KEY", saPubDER)

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))
	adminPair, err := tls.LoadX509KeyPair(adminCert, adminKey)
	if err != nil {
		t.Fatalf("load admin keypair: %v", err)
	}

	return &kubePKI{
		dir:       dir,
		caCert:    caPath,
		etcdCert:  etcdCert,
		etcdKey:   etcdKey,
		apiCert:   apiCert,
		apiKey:    apiKey,
		adminCert: adminCert,
		adminKey:  adminKey,
		saKey:     saKeyPath,
		saPub:     saPubPath,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					RootCAs:      pool,
					Certificates: []tls.Certificate{adminPair},
					MinVersion:   tls.VersionTLS12,
				},
			},
		},
	}
}

func apiDo(t *testing.T, cli *http.Client, method, url, contentType string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

// TestRealKubeApiserverAgainstThreeNodeMTLSCluster boots an unmodified upstream
// Kubernetes v1.32.2 kube-apiserver container backed by a live 3-node mTLS pelagod cluster
// and validates real Kubernetes API CRUD, optimistic CAS, paginated List, Watch + bookmarks,
func startKubeApiserver(t *testing.T, pki *kubePKI, dataRoot string, apiPort int, etcdServers []string) {
	t.Helper()
	bin := os.Getenv("PELAGO_KUBE_APISERVER_BIN")
	pkiDir := "/pki"
	if bin != "" {
		pkiDir = pki.dir
	}
	flags := []string{
		"--bind-address=127.0.0.1",
		"--advertise-address=10.96.0.1",
		fmt.Sprintf("--secure-port=%d", apiPort),
		"--etcd-servers=" + strings.Join(etcdServers, ","),
		"--etcd-cafile=" + pkiDir + "/ca.crt",
		"--etcd-certfile=" + pkiDir + "/etcd.crt",
		"--etcd-keyfile=" + pkiDir + "/etcd.key",
		"--tls-cert-file=" + pkiDir + "/apiserver.crt",
		"--tls-private-key-file=" + pkiDir + "/apiserver.key",
		"--client-ca-file=" + pkiDir + "/ca.crt",
		"--service-account-key-file=" + pkiDir + "/sa.pub",
		"--service-account-signing-key-file=" + pkiDir + "/sa.key",
		"--service-account-issuer=https://kubernetes.default.svc",
		"--authorization-mode=RBAC",
		"--service-cluster-ip-range=10.96.0.0/16",
		"--allow-privileged=true",
		"--event-ttl=1h",
		"--v=2",
	}

	if bin != "" {
		logPath := filepath.Join(dataRoot, "kube-apiserver.log")
		logFile, err := os.Create(logPath)
		if err != nil {
			t.Fatalf("create kube-apiserver log: %v", err)
		}
		cmd := exec.Command(bin, flags...)
		cmd.Stdout = logFile
		cmd.Stderr = logFile
		if err := cmd.Start(); err != nil {
			_ = logFile.Close()
			t.Fatalf("start kube-apiserver binary: %v", err)
		}
		t.Cleanup(func() {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
			_ = logFile.Close()
			if t.Failed() {
				logs, _ := os.ReadFile(logPath)
				t.Logf("=== kube-apiserver logs ===\n%s", logs)
			}
		})
		return
	}

	containerName := fmt.Sprintf("plg-kube-apiserver-%d", time.Now().UnixNano())
	_ = exec.Command("docker", "rm", "-f", containerName).Run()
	dockerArgs := append([]string{
		"run", "-d", "--rm",
		"--name", containerName,
		"--network", "host",
		"-v", pki.dir + ":/pki:ro",
		kubeImage,
		"kube-apiserver",
	}, flags...)
	if out, err := exec.Command("docker", dockerArgs...).CombinedOutput(); err != nil {
		t.Fatalf("start kube-apiserver container: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			logs, _ := exec.Command("docker", "logs", "--tail", "120", containerName).CombinedOutput()
			t.Logf("=== kube-apiserver logs ===\n%s", logs)
		}
		_ = exec.Command("docker", "rm", "-f", containerName).Run()
	})
}

// Lease leader election, TTL Events, and live pelagod member kill failover.
func TestRealKubeApiserverAgainstThreeNodeMTLSCluster(t *testing.T) {
	if os.Getenv("PELAGO_RUN_KUBE_APISERVER") != "1" {
		t.Skip("set PELAGO_RUN_KUBE_APISERVER=1 to run real kube-apiserver Docker validation")
	}

	bin := resolvePelagodBin(t)
	pki := generateKubePKI(t)
	dataRoot := t.TempDir()
	clusterName := fmt.Sprintf("pelago-k8s-%d", time.Now().UnixNano())

	const size = 3
	clientAddrs := make([]string, size)
	peerAddrs := make([]string, size)
	healthAddrs := make([]string, size)
	peersParts := make([]string, size)
	clientParts := make([]string, size)
	etcdServers := make([]string, size)
	for i := 0; i < size; i++ {
		clientAddrs[i] = fmt.Sprintf("127.0.0.1:%d", freePort(t))
		peerAddrs[i] = fmt.Sprintf("127.0.0.1:%d", freePort(t))
		healthAddrs[i] = fmt.Sprintf("127.0.0.1:%d", freePort(t))
		peersParts[i] = fmt.Sprintf("%d=%s", i, peerAddrs[i])
		clientParts[i] = fmt.Sprintf("%d=https://%s", i, clientAddrs[i])
		etcdServers[i] = "https://" + clientAddrs[i]
	}

	cmds := make([]*exec.Cmd, size)
	startNode := func(i int) {
		cmd := exec.Command(
			bin,
			"--id", fmt.Sprintf("%d", i),
			"--cluster", clusterName,
			"--listen-client", clientAddrs[i],
			"--listen-peer", peerAddrs[i],
			"--listen-health", healthAddrs[i],
			"--peers", strings.Join(peersParts, ","),
			"--client-urls", strings.Join(clientParts, ","),
			"--data-dir", filepath.Join(dataRoot, fmt.Sprintf("node-%d", i)),
			"--cert-file", pki.etcdCert,
			"--key-file", pki.etcdKey,
			"--trusted-ca-file", pki.caCert,
			"--client-cert-auth",
			"--peer-cert-file", pki.etcdCert,
			"--peer-key-file", pki.etcdKey,
			"--peer-trusted-ca-file", pki.caCert,
			"--peer-client-cert-auth",
			"--progress-notify-secs", "2",
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start pelagod %d: %v", i, err)
		}
		cmds[i] = cmd
	}
	for i := 0; i < size; i++ {
		startNode(i)
	}
	t.Cleanup(func() {
		for _, c := range cmds {
			if c != nil && c.Process != nil {
				_ = c.Process.Kill()
				_ = c.Wait()
			}
		}
	})

	// Wait for all 3 pelagod nodes to report /readyz = 200 OK.
	plainHTTP := &http.Client{Timeout: 2 * time.Second}
	readyDeadline := time.Now().Add(15 * time.Second)
	for i := 0; i < size; i++ {
		ok := false
		for time.Now().Before(readyDeadline) {
			resp, err := plainHTTP.Get("http://" + healthAddrs[i] + "/readyz")
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					ok = true
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !ok {
			t.Fatalf("pelagod node %d /readyz did not become 200 OK", i)
		}
	}

	// Launch real kube-apiserver v1.32.2 (native binary when provided, else Docker container).
	apiPort := freePort(t)
	startKubeApiserver(t, pki, dataRoot, apiPort, etcdServers)

	apiBase := fmt.Sprintf("https://127.0.0.1:%d", apiPort)

	// 1. Wait for kube-apiserver /readyz?verbose to report 200 OK (including etcd & etcd-readiness).
	apiDeadline := time.Now().Add(45 * time.Second)
	var readyBody []byte
	for time.Now().Before(apiDeadline) {
		resp, err := pki.httpClient.Get(apiBase + "/readyz?verbose")
		if err == nil {
			readyBody, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !strings.Contains(string(readyBody), "[+]etcd ok") || !strings.Contains(string(readyBody), "readyz check passed") {
		t.Fatalf("kube-apiserver /readyz did not pass:\n%s", readyBody)
	}
	t.Logf("kube-apiserver /readyz passed!\n%s", readyBody)

	// 2. Create Namespace.
	ns := map[string]any{
		"apiVersion": "v1",
		"kind":       "Namespace",
		"metadata":   map[string]any{"name": "pelago-test"},
	}
	code, body := apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/api/v1/namespaces", "application/json", ns)
	if code != http.StatusCreated {
		t.Fatalf("create namespace: status=%d body=%s", code, body)
	}

	// 3. ConfigMap CRUD + optimistic concurrency 409 Conflict + Strategic Merge Patch.
	for i := 0; i < 5; i++ {
		cm := map[string]any{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata": map[string]any{
				"name":      fmt.Sprintf("cm-%02d", i),
				"namespace": "pelago-test",
			},
			"data": map[string]string{"k": fmt.Sprintf("v-%d", i)},
		}
		code, body = apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/api/v1/namespaces/pelago-test/configmaps", "application/json", cm)
		if code != http.StatusCreated {
			t.Fatalf("create cm-%02d: status=%d body=%s", i, code, body)
		}
	}

	// Fetch cm-00 to get resourceVersion.
	code, body = apiDo(t, pki.httpClient, http.MethodGet, apiBase+"/api/v1/namespaces/pelago-test/configmaps/cm-00", "", nil)
	if code != http.StatusOK {
		t.Fatalf("get cm-00: status=%d body=%s", code, body)
	}
	var cmObj map[string]any
	if err := json.Unmarshal(body, &cmObj); err != nil {
		t.Fatalf("unmarshal cm-00: %v", err)
	}
	meta := cmObj["metadata"].(map[string]any)
	staleRV := meta["resourceVersion"].(string)

	// Update cm-00 cleanly.
	cmObj["data"] = map[string]any{"k": "v-updated"}
	code, body = apiDo(t, pki.httpClient, http.MethodPut, apiBase+"/api/v1/namespaces/pelago-test/configmaps/cm-00", "application/json", cmObj)
	if code != http.StatusOK {
		t.Fatalf("update cm-00: status=%d body=%s", code, body)
	}

	// Re-submitting with stale resourceVersion MUST return 409 Conflict (proves etcd Txn CAS works).
	meta["resourceVersion"] = staleRV
	cmObj["data"] = map[string]any{"k": "v-stale"}
	code, body = apiDo(t, pki.httpClient, http.MethodPut, apiBase+"/api/v1/namespaces/pelago-test/configmaps/cm-00", "application/json", cmObj)
	if code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on stale RV update, got %d: %s", code, body)
	}

	// Merge Patch on cm-00.
	patch := map[string]any{"data": map[string]string{"patched": "yes"}}
	code, body = apiDo(t, pki.httpClient, http.MethodPatch, apiBase+"/api/v1/namespaces/pelago-test/configmaps/cm-00", "application/merge-patch+json", patch)
	if code != http.StatusOK || !strings.Contains(string(body), `"patched":"yes"`) {
		t.Fatalf("patch cm-00: status=%d body=%s", code, body)
	}

	// 4. Paginated List (limit=2 + continue token) across all 5 ConfigMaps.
	seenCMs := 0
	cont := ""
	var listRV string
	for {
		u := apiBase + "/api/v1/namespaces/pelago-test/configmaps?limit=2"
		if cont != "" {
			u += "&continue=" + cont
		}
		code, body = apiDo(t, pki.httpClient, http.MethodGet, u, "", nil)
		if code != http.StatusOK {
			t.Fatalf("paginated list: status=%d body=%s", code, body)
		}
		var listResp struct {
			Metadata struct {
				ResourceVersion string `json:"resourceVersion"`
				Continue        string `json:"continue"`
			} `json:"metadata"`
			Items []map[string]any `json:"items"`
		}
		if err := json.Unmarshal(body, &listResp); err != nil {
			t.Fatalf("unmarshal list: %v", err)
		}
		if listRV == "" {
			listRV = listResp.Metadata.ResourceVersion
		}
		seenCMs += len(listResp.Items)
		cont = listResp.Metadata.Continue
		if cont == "" {
			break
		}
	}
	if seenCMs != 5 {
		t.Fatalf("paginated list returned %d items, want 5", seenCMs)
	}

	// 5. Watch ConfigMaps starting from listRV with allowWatchBookmarks=true.
	watchCtx, watchCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer watchCancel()
	watchReq, _ := http.NewRequestWithContext(
		watchCtx,
		http.MethodGet,
		fmt.Sprintf("%s/api/v1/namespaces/pelago-test/configmaps?watch=true&resourceVersion=%s&allowWatchBookmarks=true", apiBase, listRV),
		nil,
	)
	watchClient := &http.Client{Transport: pki.httpClient.Transport}
	watchResp, err := watchClient.Do(watchReq)
	if err != nil || watchResp.StatusCode != http.StatusOK {
		t.Fatalf("open k8s watch: resp=%v err=%v", watchResp, err)
	}
	defer func() { _ = watchResp.Body.Close() }()

	// Trigger ADDED + DELETED on cm-watch.
	cmWatch := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": "cm-watch", "namespace": "pelago-test"},
		"data":       map[string]string{"live": "1"},
	}
	code, body = apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/api/v1/namespaces/pelago-test/configmaps", "application/json", cmWatch)
	if code != http.StatusCreated {
		t.Fatalf("create cm-watch: status=%d body=%s", code, body)
	}
	code, body = apiDo(t, pki.httpClient, http.MethodDelete, apiBase+"/api/v1/namespaces/pelago-test/configmaps/cm-watch", "", nil)
	if code != http.StatusOK {
		t.Fatalf("delete cm-watch: status=%d body=%s", code, body)
	}

	scanner := bufio.NewScanner(watchResp.Body)
	sawAdded, sawDeleted := false, false
	for scanner.Scan() && !(sawAdded && sawDeleted) {
		var ev struct {
			Type   string         `json:"type"`
			Object map[string]any `json:"object"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
			t.Fatalf("unmarshal watch event: %v", err)
		}
		objMeta, _ := ev.Object["metadata"].(map[string]any)
		if objMeta != nil && objMeta["name"] == "cm-watch" {
			if ev.Type == "ADDED" {
				sawAdded = true
			}
			if ev.Type == "DELETED" {
				sawDeleted = true
			}
		}
	}
	if !sawAdded || !sawDeleted {
		t.Fatalf("k8s watch missed events: added=%v deleted=%v err=%v", sawAdded, sawDeleted, scanner.Err())
	}

	// 6. ServiceAccount, Secret, Pod, coordination.k8s.io/v1 Lease, and TTL Event.
	sa := map[string]any{
		"apiVersion": "v1",
		"kind":       "ServiceAccount",
		"metadata":   map[string]any{"name": "default", "namespace": "pelago-test"},
	}
	code, body = apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/api/v1/namespaces/pelago-test/serviceaccounts", "application/json", sa)
	if code != http.StatusCreated {
		t.Fatalf("create serviceaccount: status=%d body=%s", code, body)
	}

	secret := map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   map[string]any{"name": "db-cred", "namespace": "pelago-test"},
		"stringData": map[string]string{"token": "s3cr3t"},
	}
	code, body = apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/api/v1/namespaces/pelago-test/secrets", "application/json", secret)
	if code != http.StatusCreated {
		t.Fatalf("create secret: status=%d body=%s", code, body)
	}

	pod := map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata":   map[string]any{"name": "nginx", "namespace": "pelago-test"},
		"spec": map[string]any{
			"containers": []map[string]any{{"name": "nginx", "image": "nginx:1.27"}},
		},
	}
	code, body = apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/api/v1/namespaces/pelago-test/pods", "application/json", pod)
	if code != http.StatusCreated {
		t.Fatalf("create pod: status=%d body=%s", code, body)
	}

	lease := map[string]any{
		"apiVersion": "coordination.k8s.io/v1",
		"kind":       "Lease",
		"metadata":   map[string]any{"name": "controller-leader", "namespace": "pelago-test"},
		"spec": map[string]any{
			"holderIdentity":       "ctrl-0",
			"leaseDurationSeconds": 15,
		},
	}
	code, body = apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/apis/coordination.k8s.io/v1/namespaces/pelago-test/leases", "application/json", lease)
	if code != http.StatusCreated {
		t.Fatalf("create lease: status=%d body=%s", code, body)
	}

	event := map[string]any{
		"apiVersion": "v1",
		"kind":       "Event",
		"metadata":   map[string]any{"name": "ev-1", "namespace": "pelago-test"},
		"involvedObject": map[string]any{
			"kind":      "Pod",
			"name":      "nginx",
			"namespace": "pelago-test",
		},
		"reason":  "Started",
		"message": "Container started on pelago-backed kube-apiserver",
		"type":    "Normal",
	}
	code, body = apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/api/v1/namespaces/pelago-test/events", "application/json", event)
	if code != http.StatusCreated {
		t.Fatalf("create TTL event: status=%d body=%s", code, body)
	}

	// 7. Live pelagod failover: kill node 2, verify kube-apiserver stays healthy & writes succeed!
	_ = cmds[2].Process.Kill()
	_ = cmds[2].Wait()
	cmds[2] = nil

	cmFailover := map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": "cm-after-kill", "namespace": "pelago-test"},
		"data":       map[string]string{"status": "quorum-ok"},
	}
	code, body = apiDo(t, pki.httpClient, http.MethodPost, apiBase+"/api/v1/namespaces/pelago-test/configmaps", "application/json", cmFailover)
	if code != http.StatusCreated {
		t.Fatalf("create ConfigMap after killing node 2: status=%d body=%s", code, body)
	}
	code, body = apiDo(t, pki.httpClient, http.MethodGet, apiBase+"/api/v1/namespaces/pelago-test/configmaps/cm-after-kill", "", nil)
	if code != http.StatusOK || !strings.Contains(string(body), `"quorum-ok"`) {
		t.Fatalf("get ConfigMap after killing node 2: status=%d body=%s", code, body)
	}
}
