/*
Copyright 2026 The Kubernetes Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	mcpv1alpha1 "github.com/kubernetes-sigs/mcp-lifecycle-operator/api/v1alpha1"
	webhookv1alpha1 "github.com/kubernetes-sigs/mcp-lifecycle-operator/internal/webhook/v1alpha1"
)

var (
	ctx       context.Context
	cancel    context.CancelFunc
	testEnv   *envtest.Environment
	cfg       *rest.Config
	k8sClient client.Client
)

func TestWebhooks(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "MCPServer Webhook Suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))

	ctx, cancel = context.WithCancel(context.TODO())

	By("bootstrapping test environment")
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		WebhookInstallOptions: envtest.WebhookInstallOptions{
			Paths: []string{filepath.Join("..", "..", "..", "config", "webhook")},
		},
	}

	var err error
	err = mcpv1alpha1.AddToScheme(scheme.Scheme)
	Expect(err).NotTo(HaveOccurred())

	cfg, err = testEnv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(cfg).NotTo(BeNil())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	Expect(err).NotTo(HaveOccurred())
	Expect(k8sClient).NotTo(BeNil())

	// Start a controller-manager with the webhook server
	webhookInstallOptions := &testEnv.WebhookInstallOptions
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme.Scheme,
		WebhookServer: webhook.NewServer(webhook.Options{
			Host:    webhookInstallOptions.LocalServingHost,
			Port:    webhookInstallOptions.LocalServingPort,
			CertDir: webhookInstallOptions.LocalServingCertDir,
		}),
		LeaderElection: false,
		Metrics: metricsserver.Options{
			BindAddress: "0",
		},
	})
	Expect(err).NotTo(HaveOccurred())

	Expect(webhookv1alpha1.SetupMCPServerWebhookWithManager(mgr)).To(Succeed())

	// Run manager in background
	go func() {
		defer GinkgoRecover()
		err = mgr.Start(ctx)
		Expect(err).NotTo(HaveOccurred())
	}()

	// Wait for the webhook server to be ready
	dialer := &net.Dialer{Timeout: time.Second}
	addrPort := fmt.Sprintf("%s:%d",
		webhookInstallOptions.LocalServingHost,
		webhookInstallOptions.LocalServingPort)
	Eventually(func() error {
		conn, err := tls.DialWithDialer(dialer, "tcp", addrPort, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // test-only TLS skip
		if err != nil {
			return err
		}
		return conn.Close()
	}, 5*time.Second, 100*time.Millisecond).Should(Succeed())
})

var _ = AfterSuite(func() {
	By("tearing down the test environment")
	cancel()
	Eventually(func() error {
		return testEnv.Stop()
	}, time.Minute, time.Second).Should(Succeed())
})

// --- helpers ----------------------------------------------------------------

func validMCPServer(name, ns string) *mcpv1alpha1.MCPServer {
	return &mcpv1alpha1.MCPServer{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: mcpv1alpha1.MCPServerSpec{
			Source: mcpv1alpha1.Source{
				Type: mcpv1alpha1.SourceTypeContainerImage,
				ContainerImage: &mcpv1alpha1.ContainerImageSource{
					Ref: "example.io/mcp-server:latest",
				},
			},
			Config: mcpv1alpha1.ServerConfig{Port: 8080},
		},
	}
}

// --- tests ------------------------------------------------------------------

var _ = Describe("MCPServer Webhook", func() {
	var ns *corev1.Namespace

	BeforeEach(func() {
		ns = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "webhook-test-"}}
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
	})

	AfterEach(func() {
		Expect(k8sClient.Delete(ctx, ns)).To(Succeed())
	})

	// -----------------------------------------------------------------------
	// ValidateCreate — storage mount path uniqueness
	// -----------------------------------------------------------------------

	Describe("ValidateCreate", func() {
		Context("storage mount path uniqueness", func() {
			It("should accept two mounts with distinct paths", func() {
				s := validMCPServer("ok-two-mounts", ns.Name)
				s.Spec.Config.Storage = []mcpv1alpha1.StorageMount{
					{Path: "/etc/config", Source: mcpv1alpha1.StorageSource{
						Type: mcpv1alpha1.StorageTypeConfigMap,
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "cm1"},
						},
					}},
					{Path: "/etc/secret", Source: mcpv1alpha1.StorageSource{
						Type:   mcpv1alpha1.StorageTypeSecret,
						Secret: &corev1.SecretVolumeSource{SecretName: "s1"},
					}},
				}
				Expect(k8sClient.Create(ctx, s)).To(Succeed())
			})

			It("should reject two mounts that share the same path", func() {
				s := validMCPServer("dup-mount-path", ns.Name)
				s.Spec.Config.Storage = []mcpv1alpha1.StorageMount{
					{Path: "/etc/config", Source: mcpv1alpha1.StorageSource{
						Type: mcpv1alpha1.StorageTypeConfigMap,
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "cm1"},
						},
					}},
					{Path: "/etc/config", Source: mcpv1alpha1.StorageSource{
						Type: mcpv1alpha1.StorageTypeConfigMap,
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "cm2"},
						},
					}},
				}
				err := k8sClient.Create(ctx, s)
				Expect(err).To(HaveOccurred())
				Expect(apierrors.IsInvalid(err)).To(BeTrue())
				// Either the CRD list-map uniqueness constraint or the webhook fires first;
				// both correctly reject the request.
				Expect(err.Error()).To(Or(
					ContainSubstring("duplicate mount path"),
					ContainSubstring("Duplicate value"),
				))
			})
		})

		Context("env var name validation", func() {
			It("should accept a well-formed env var name", func() {
				s := validMCPServer("ok-env-name", ns.Name)
				s.Spec.Config.Env = []corev1.EnvVar{{Name: "MY_VAR", Value: "hello"}}
				Expect(k8sClient.Create(ctx, s)).To(Succeed())
			})

			It("should reject an env var with an empty name", func() {
				s := validMCPServer("empty-env-name", ns.Name)
				s.Spec.Config.Env = []corev1.EnvVar{{Name: "", Value: "hello"}}
				err := k8sClient.Create(ctx, s)
				Expect(err).To(HaveOccurred())
				Expect(apierrors.IsInvalid(err)).To(BeTrue())
				Expect(err.Error()).To(ContainSubstring("name"))
			})

			It("should reject an env var name that is not a valid C identifier", func() {
				s := validMCPServer("bad-env-name", ns.Name)
				s.Spec.Config.Env = []corev1.EnvVar{{Name: "1BAD_NAME", Value: "v"}}
				err := k8sClient.Create(ctx, s)
				Expect(err).To(HaveOccurred())
				Expect(apierrors.IsInvalid(err)).To(BeTrue())
				Expect(err.Error()).To(ContainSubstring("invalid env var name"))
			})

			It("should reject an env var that sets both value and valueFrom", func() {
				s := validMCPServer("env-both-value-and-from", ns.Name)
				s.Spec.Config.Env = []corev1.EnvVar{{
					Name:  "MY_VAR",
					Value: "literal",
					ValueFrom: &corev1.EnvVarSource{
						ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: "cm"},
							Key:                  "key",
						},
					},
				}}
				err := k8sClient.Create(ctx, s)
				Expect(err).To(HaveOccurred())
				Expect(apierrors.IsInvalid(err)).To(BeTrue())
				Expect(err.Error()).To(ContainSubstring("may not set both value and valueFrom"))
			})

			It("should reject an env var valueFrom with multiple sources", func() {
				s := validMCPServer("env-multi-from", ns.Name)
				s.Spec.Config.Env = []corev1.EnvVar{{
					Name: "MY_VAR",
					ValueFrom: &corev1.EnvVarSource{
						ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: "cm"},
							Key:                  "key",
						},
						SecretKeyRef: &corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: "secret"},
							Key:                  "key",
						},
					},
				}}
				err := k8sClient.Create(ctx, s)
				Expect(err).To(HaveOccurred())
				Expect(apierrors.IsInvalid(err)).To(BeTrue())
				Expect(err.Error()).To(ContainSubstring("at most one of"))
			})
		})
	})

	// -----------------------------------------------------------------------
	// ValidateUpdate — port immutability
	// -----------------------------------------------------------------------

	Describe("ValidateUpdate", func() {
		Context("port immutability", func() {
			It("should allow updating a field other than port", func() {
				s := validMCPServer("update-ok", ns.Name)
				Expect(k8sClient.Create(ctx, s)).To(Succeed())

				// Fetch then update replicas (unrelated to port)
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(s), s)).To(Succeed())
				replicas := int32(2)
				s.Spec.Runtime.Replicas = &replicas
				Expect(k8sClient.Update(ctx, s)).To(Succeed())
			})

			It("should reject a change to spec.config.port", func() {
				s := validMCPServer("immutable-port", ns.Name)
				Expect(k8sClient.Create(ctx, s)).To(Succeed())

				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(s), s)).To(Succeed())
				s.Spec.Config.Port = 9090 // was 8080
				err := k8sClient.Update(ctx, s)
				Expect(err).To(HaveOccurred())
				Expect(apierrors.IsInvalid(err)).To(BeTrue())
				Expect(err.Error()).To(ContainSubstring("port is immutable"))
			})
		})

		Context("storage mount path uniqueness on update", func() {
			It("should reject an update that introduces a duplicate mount path", func() {
				s := validMCPServer("update-dup-path", ns.Name)
				s.Spec.Config.Storage = []mcpv1alpha1.StorageMount{
					{Path: "/data/a", Source: mcpv1alpha1.StorageSource{
						Type:     mcpv1alpha1.StorageTypeEmptyDir,
						EmptyDir: &corev1.EmptyDirVolumeSource{},
					}},
				}
				Expect(k8sClient.Create(ctx, s)).To(Succeed())

				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(s), s)).To(Succeed())
				s.Spec.Config.Storage = append(s.Spec.Config.Storage,
					mcpv1alpha1.StorageMount{
						Path: "/data/a", // duplicate
						Source: mcpv1alpha1.StorageSource{
							Type:     mcpv1alpha1.StorageTypeEmptyDir,
							EmptyDir: &corev1.EmptyDirVolumeSource{},
						},
					},
				)
				err := k8sClient.Update(ctx, s)
				Expect(err).To(HaveOccurred())
				Expect(apierrors.IsInvalid(err)).To(BeTrue())
				// Either the CRD list-map uniqueness constraint or the webhook fires first.
				Expect(err.Error()).To(Or(
					ContainSubstring("duplicate mount path"),
					ContainSubstring("Duplicate value"),
				))
			})
		})
	})

	// -----------------------------------------------------------------------
	// ValidateDelete — always allowed
	// -----------------------------------------------------------------------

	Describe("ValidateDelete", func() {
		It("should allow deletion of any MCPServer", func() {
			s := validMCPServer("delete-ok", ns.Name)
			Expect(k8sClient.Create(ctx, s)).To(Succeed())
			Expect(k8sClient.Delete(ctx, s)).To(Succeed())
		})
	})
})

// Force runtime import so the package-level init is preserved.
var _ = runtime.GOMAXPROCS
