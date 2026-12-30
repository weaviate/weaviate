//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package docker

import (
	"context"
	"fmt"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/pkg/errors"
	"github.com/testcontainers/testcontainers-go"
	tescontainersnetwork "github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
	"golang.org/x/sync/errgroup"

	modstgazure "github.com/weaviate/weaviate/modules/backup-azure"
	modstgfilesystem "github.com/weaviate/weaviate/modules/backup-filesystem"
	modstggcs "github.com/weaviate/weaviate/modules/backup-gcs"
	modstgs3 "github.com/weaviate/weaviate/modules/backup-s3"
	modgenerativeanthropic "github.com/weaviate/weaviate/modules/generative-anthropic"
	modgenerativeanyscale "github.com/weaviate/weaviate/modules/generative-anyscale"
	modgenerativeaws "github.com/weaviate/weaviate/modules/generative-aws"
	modgenerativecohere "github.com/weaviate/weaviate/modules/generative-cohere"
	modgenerativecontextualai "github.com/weaviate/weaviate/modules/generative-contextualai"
	modgenerativedeepseek "github.com/weaviate/weaviate/modules/generative-deepseek"
	modgenerativedigitalocean "github.com/weaviate/weaviate/modules/generative-digitalocean"
	modgenerativefriendliai "github.com/weaviate/weaviate/modules/generative-friendliai"
	modgenerativegoogle "github.com/weaviate/weaviate/modules/generative-google"
	modgenerativemeta "github.com/weaviate/weaviate/modules/generative-meta"
	modgenerativenvidia "github.com/weaviate/weaviate/modules/generative-nvidia"
	modgenerativeollama "github.com/weaviate/weaviate/modules/generative-ollama"
	modgenerativeopenai "github.com/weaviate/weaviate/modules/generative-openai"
	modgenerativexai "github.com/weaviate/weaviate/modules/generative-xai"
	modmulti2multivecjinaai "github.com/weaviate/weaviate/modules/multi2multivec-jinaai"
	modmulti2vecaws "github.com/weaviate/weaviate/modules/multi2vec-aws"
	modmulti2veccohere "github.com/weaviate/weaviate/modules/multi2vec-cohere"
	modmulti2vecgoogle "github.com/weaviate/weaviate/modules/multi2vec-google"
	modmulti2vecjinaai "github.com/weaviate/weaviate/modules/multi2vec-jinaai"
	modmulti2vecnvidia "github.com/weaviate/weaviate/modules/multi2vec-nvidia"
	modmulti2vectwelvelabs "github.com/weaviate/weaviate/modules/multi2vec-twelvelabs"
	modmulti2vecvoyageai "github.com/weaviate/weaviate/modules/multi2vec-voyageai"
	modsloads3 "github.com/weaviate/weaviate/modules/offload-s3"
	modqnaopenai "github.com/weaviate/weaviate/modules/qna-openai"
	modrerankercohere "github.com/weaviate/weaviate/modules/reranker-cohere"
	modrerankercontextualai "github.com/weaviate/weaviate/modules/reranker-contextualai"
	modrerankerdigitalocean "github.com/weaviate/weaviate/modules/reranker-digitalocean"
	modrerankerjinaai "github.com/weaviate/weaviate/modules/reranker-jinaai"
	modrerankernvidia "github.com/weaviate/weaviate/modules/reranker-nvidia"
	modrerankeropenai "github.com/weaviate/weaviate/modules/reranker-openai"
	modrerankertypesafeai "github.com/weaviate/weaviate/modules/reranker-typesafeai"
	modrerankervoyageai "github.com/weaviate/weaviate/modules/reranker-voyageai"
	modtext2colbertjinaai "github.com/weaviate/weaviate/modules/text2multivec-jinaai"
	modaws "github.com/weaviate/weaviate/modules/text2vec-aws"
	modcohere "github.com/weaviate/weaviate/modules/text2vec-cohere"
	moddigitalocean "github.com/weaviate/weaviate/modules/text2vec-digitalocean"
	modgoogle "github.com/weaviate/weaviate/modules/text2vec-google"
	modhuggingface "github.com/weaviate/weaviate/modules/text2vec-huggingface"
	modjinaai "github.com/weaviate/weaviate/modules/text2vec-jinaai"
	modmistral "github.com/weaviate/weaviate/modules/text2vec-mistral"
	modmodel2vec "github.com/weaviate/weaviate/modules/text2vec-model2vec"
	modmorph "github.com/weaviate/weaviate/modules/text2vec-morph"
	modnvidia "github.com/weaviate/weaviate/modules/text2vec-nvidia"
	modollama "github.com/weaviate/weaviate/modules/text2vec-ollama"
	modopenai "github.com/weaviate/weaviate/modules/text2vec-openai"
	modvoyageai "github.com/weaviate/weaviate/modules/text2vec-voyageai"
	modweaviateembed "github.com/weaviate/weaviate/modules/text2vec-weaviate"
)

const (
	// envTestWeaviateImage can be passed to tests to spin up docker compose with given image
	envTestWeaviateImage = "TEST_WEAVIATE_IMAGE"
	// envTestText2vecTransformersImage adds ability to pass a custom image to module tests
	envTestText2vecTransformersImage = "TEST_TEXT2VEC_TRANSFORMERS_IMAGE"
	// envTestText2vecContextionaryImage adds ability to pass a custom image to module tests
	envTestText2vecContextionaryImage = "TEST_TEXT2VEC_CONTEXTIONARY_IMAGE"
	// envTestQnATransformersImage adds ability to pass a custom image to module tests
	envTestQnATransformersImage = "TEST_QNA_TRANSFORMERS_IMAGE"
	// envTestSUMTransformersImage adds ability to pass a custom image to module tests
	envTestSUMTransformersImage = "TEST_SUM_TRANSFORMERS_IMAGE"
	// envTestMulti2VecCLIPImage adds ability to pass a custom CLIP image to module tests
	envTestMulti2VecCLIPImage = "TEST_MULTI2VEC_CLIP_IMAGE"
	// envTestMulti2VecBindImage adds ability to pass a custom BIND image to module tests
	envTestMulti2VecBindImage = "TEST_MULTI2VEC_BIND_IMAGE"
	// envTestImg2VecNeuralImage adds ability to pass a custom Im2Vec Neural image to module tests
	envTestImg2VecNeuralImage = "TEST_IMG2VEC_NEURAL_IMAGE"
	// envTestRerankerTransformersImage adds ability to pass a custom image to module tests
	envTestRerankerTransformersImage = "TEST_RERANKER_TRANSFORMERS_IMAGE"
	// envTestText2vecModel2VecImage adds ability to pass a custom image to module tests
	envTestText2vecModel2VecImage = "TEST_TEXT2VEC_MODEL2VEC_IMAGE"
	// envTestMockOIDCImage adds ability to pass a custom image to module tests
	envTestMockOIDCImage = "TEST_MOCKOIDC_IMAGE"
	// envTestMockOIDCHelperImage adds ability to pass a custom image to module tests
	envTestMockOIDCHelperImage = "TEST_MOCKOIDC_HELPER_IMAGE"
)

const (
	Ref2VecCentroid = "ref2vec-centroid"
)

// TestWeaviateLicenseKey is a well-formed test key; Weaviate only form-checks it.
const TestWeaviateLicenseKey = "wv8.lic_01ARZ3NDEKTSV4RRFFQ69G5FAV.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"

type Compose struct {
	netOctet                    int // second octet of this cluster's subnet, set in Start
	enableModules               []string
	withMinIO                   bool
	withGCS                     bool
	withAzurite                 bool
	withBackendFilesystem       bool
	withBackendS3               bool
	withBackendS3Buckets        map[string]string
	withBackupS3Bucket          string
	withOffloadS3Bucket         string
	withBackendGCS              bool
	withBackendGCSBucket        string
	withBackendAzure            bool
	withBackendAzureContainer   string
	withTransformers            bool
	withTransformersImage       string
	withModel2Vec               bool
	withContextionary           bool
	withQnATransformers         bool
	withWeaviateExposeGRPCPort  bool
	withWeaviateExposeDebugPort bool
	withWeaviateExposeRaftPorts bool
	withWeaviateTmpfsData       bool
	withSecondWeaviate          bool
	withWeaviateCluster         bool
	withWeaviateClusterSize     int

	withWeaviateBasicAuth          bool
	withWeaviateBasicAuthUsername  string
	withWeaviateBasicAuthPassword  string
	withWeaviateApiKey             bool
	weaviateApiKeyUsers            []ApiKeyUser
	weaviateAdminlistAdminUsers    []string
	weaviateAdminlistReadOnlyUsers []string
	withWeaviateDbUsers            bool
	withWeaviateNamespaces         bool
	withLicenseKeyFile             bool
	licenseKey                     string
	withWeaviateRbac               bool
	weaviateRbacRoots              []string
	weaviateRbacRootGroups         []string
	weaviateRbacViewerGroups       []string
	weaviateRbacViewers            []string
	withSUMTransformers            bool
	withCentroid                   bool
	withCLIP                       bool
	withGoogleApiKey               string
	withBind                       bool
	withImg2Vec                    bool
	withRerankerTransformers       bool
	withOllamaVectorizer           bool
	withOllamaGenerative           bool
	withAutoschema                 bool
	withMockOIDC                   bool
	withMockOIDCWithCertificate    bool
	withMockOIDCNamespacedUsers    bool
	weaviateEnvs                   map[string]string
	removeEnvs                     map[string]struct{}
	weaviateFiles                  []testcontainers.ContainerFile
	weaviateHostGateway            bool
	weaviateDataVolumes            bool
}

func New() *Compose {
	return &Compose{enableModules: []string{}, weaviateEnvs: make(map[string]string), removeEnvs: make(map[string]struct{}), withBackendS3Buckets: make(map[string]string)}
}

func (d *Compose) WithGCS() *Compose {
	d.withGCS = true
	d.enableModules = append(d.enableModules, modstggcs.Name)
	return d
}

func (d *Compose) WithAzurite() *Compose {
	d.withAzurite = true
	d.enableModules = append(d.enableModules, modstgazure.Name)
	return d
}

func (d *Compose) WithText2VecTransformers() *Compose {
	d.withTransformers = true
	d.enableModules = append(d.enableModules, Text2VecTransformers)
	return d
}

func (d *Compose) WithText2VecTransformersImage(image string) *Compose {
	d.withTransformers = true
	d.withTransformersImage = image
	d.enableModules = append(d.enableModules, Text2VecTransformers)
	return d
}

func (d *Compose) WithText2VecContextionary() *Compose {
	d.withContextionary = true
	d.enableModules = append(d.enableModules, Text2VecContextionary)
	return d
}

func (d *Compose) WithText2VecOllama() *Compose {
	d.withOllamaVectorizer = true
	d.enableModules = append(d.enableModules, modollama.Name)
	return d
}

func (d *Compose) WithQnATransformers() *Compose {
	d.withQnATransformers = true
	d.enableModules = append(d.enableModules, QnATransformers)
	return d
}

func (d *Compose) WithBackendFilesystem() *Compose {
	d.withBackendFilesystem = true
	d.enableModules = append(d.enableModules, modstgfilesystem.Name)
	return d
}

// WithBackendS3 will prepare MinIO
func (d *Compose) WithBackendS3(bucket, region string) *Compose {
	d.withBackendS3 = true
	d.withBackupS3Bucket = bucket
	d.withBackendS3Buckets[bucket] = region
	d.withMinIO = true
	d.enableModules = append(d.enableModules, modstgs3.Name)
	return d
}

// WithOffloadS3 will prepare MinIO
func (d *Compose) WithOffloadS3(bucket, region string) *Compose {
	d.withBackendS3 = true
	d.withOffloadS3Bucket = bucket
	d.withBackendS3Buckets[bucket] = region
	d.withMinIO = true
	d.enableModules = append(d.enableModules, modsloads3.Name)
	return d
}

func (d *Compose) WithBackendGCS(bucket string) *Compose {
	d.withBackendGCS = true
	d.withBackendGCSBucket = bucket
	d.withGCS = true
	d.enableModules = append(d.enableModules, modstggcs.Name)
	return d
}

func (d *Compose) WithBackendAzure(container string) *Compose {
	d.withBackendAzure = true
	d.withBackendAzureContainer = container
	d.withAzurite = true
	d.enableModules = append(d.enableModules, modstgazure.Name)
	return d
}

func (d *Compose) WithSUMTransformers() *Compose {
	d.withSUMTransformers = true
	d.enableModules = append(d.enableModules, SUMTransformers)
	return d
}

func (d *Compose) WithMulti2VecCLIP() *Compose {
	d.withCLIP = true
	d.enableModules = append(d.enableModules, Multi2VecCLIP)
	return d
}

func (d *Compose) WithMulti2VecGoogle(apiKey string) *Compose {
	d.withGoogleApiKey = apiKey
	d.enableModules = append(d.enableModules, modmulti2vecgoogle.Name)
	return d
}

func (d *Compose) WithMulti2VecCohere(apiKey string) *Compose {
	d.weaviateEnvs["COHERE_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modmulti2veccohere.Name)
	return d
}

func (d *Compose) WithMulti2VecNvidia(apiKey string) *Compose {
	d.weaviateEnvs["NVIDIA_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modmulti2vecnvidia.Name)
	return d
}

func (d *Compose) WithMulti2VecVoyageAI(apiKey string) *Compose {
	d.weaviateEnvs["VOYAGEAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modmulti2vecvoyageai.Name)
	return d
}

func (d *Compose) WithMulti2VecJinaAI(apiKey string) *Compose {
	d.weaviateEnvs["JINAAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modmulti2vecjinaai.Name)
	return d
}

func (d *Compose) WithMulti2VecTwelveLabs(apiKey string) *Compose {
	d.weaviateEnvs["TWELVELABS_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modmulti2vectwelvelabs.Name)
	return d
}

func (d *Compose) WithMulti2MultivecJinaAI(apiKey string) *Compose {
	d.weaviateEnvs["JINAAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modmulti2multivecjinaai.Name)
	return d
}

func (d *Compose) WithMulti2VecBind() *Compose {
	d.withBind = true
	d.enableModules = append(d.enableModules, Multi2VecBind)
	return d
}

func (d *Compose) WithImg2VecNeural() *Compose {
	d.withImg2Vec = true
	d.enableModules = append(d.enableModules, Img2VecNeural)
	return d
}

func (d *Compose) WithRef2VecCentroid() *Compose {
	d.withCentroid = true
	d.enableModules = append(d.enableModules, Ref2VecCentroid)
	return d
}

func (d *Compose) WithText2VecOpenAI(openAIApiKey, openAIOrganization, azureApiKey string) *Compose {
	d.weaviateEnvs["OPENAI_APIKEY"] = openAIApiKey
	d.weaviateEnvs["OPENAI_ORGANIZATION"] = openAIOrganization
	d.weaviateEnvs["AZURE_APIKEY"] = azureApiKey
	d.enableModules = append(d.enableModules, modopenai.Name)
	return d
}

func (d *Compose) WithText2VecMorph(apiKey string) *Compose {
	d.weaviateEnvs["MORPH_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modmorph.Name)
	return d
}

func (d *Compose) WithText2VecCohere(apiKey string) *Compose {
	d.weaviateEnvs["COHERE_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modcohere.Name)
	return d
}

func (d *Compose) WithText2VecDigitalOcean(apiKey string) *Compose {
	d.weaviateEnvs["DIGITALOCEAN_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, moddigitalocean.Name)
	return d
}

func (d *Compose) WithText2VecVoyageAI(apiKey string) *Compose {
	d.weaviateEnvs["VOYAGEAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modvoyageai.Name)
	return d
}

func (d *Compose) WithText2VecGoogle(apiKey string) *Compose {
	d.withGoogleApiKey = apiKey
	d.enableModules = append(d.enableModules, modgoogle.Name)
	return d
}

func (d *Compose) WithText2VecAWS(accessKey, secretKey, sessionToken string) *Compose {
	d.weaviateEnvs["AWS_ACCESS_KEY"] = accessKey
	d.weaviateEnvs["AWS_SECRET_KEY"] = secretKey
	d.weaviateEnvs["AWS_SESSION_TOKEN"] = sessionToken
	d.enableModules = append(d.enableModules, modaws.Name)
	return d
}

func (d *Compose) WithMulti2VecAWS(accessKey, secretKey, sessionToken string) *Compose {
	d.weaviateEnvs["AWS_ACCESS_KEY"] = accessKey
	d.weaviateEnvs["AWS_SECRET_KEY"] = secretKey
	d.weaviateEnvs["AWS_SESSION_TOKEN"] = sessionToken
	d.enableModules = append(d.enableModules, modmulti2vecaws.Name)
	return d
}

func (d *Compose) WithText2VecHuggingFace(apiKey string) *Compose {
	d.weaviateEnvs["HUGGINGFACE_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modhuggingface.Name)
	return d
}

func (d *Compose) WithText2VecWeaviate() *Compose {
	d.enableModules = append(d.enableModules, modweaviateembed.Name)
	return d
}

func (d *Compose) WithGenerativeOpenAI(openAIApiKey, openAIOrganization, azureApiKey string) *Compose {
	d.weaviateEnvs["OPENAI_APIKEY"] = openAIApiKey
	d.weaviateEnvs["OPENAI_ORGANIZATION"] = openAIOrganization
	d.weaviateEnvs["AZURE_APIKEY"] = azureApiKey
	d.enableModules = append(d.enableModules, modgenerativeopenai.Name)
	return d
}

func (d *Compose) WithGenerativeNvidia(apiKey string) *Compose {
	d.weaviateEnvs["NVIDIA_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativenvidia.Name)
	return d
}

func (d *Compose) WithGenerativeXAI(apiKey string) *Compose {
	d.weaviateEnvs["XAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativexai.Name)
	return d
}

func (d *Compose) WithGenerativeDigitalOcean(apiKey string) *Compose {
	d.weaviateEnvs["DIGITALOCEAN_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativedigitalocean.Name)
	return d
}

func (d *Compose) WithGenerativeMeta(apiKey string) *Compose {
	d.weaviateEnvs["META_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativemeta.Name)
	return d
}

func (d *Compose) WithGenerativeDeepseek(apiKey string) *Compose {
	d.weaviateEnvs["DEEPSEEK_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativedeepseek.Name)
	return d
}

func (d *Compose) WithText2VecJinaAI(apiKey string) *Compose {
	d.weaviateEnvs["JINAAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modjinaai.Name)
	return d
}

func (d *Compose) WithText2MultivecJinaAI(apiKey string) *Compose {
	d.weaviateEnvs["JINAAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modtext2colbertjinaai.Name)
	return d
}

func (d *Compose) WithRerankerJinaAI(apiKey string) *Compose {
	d.weaviateEnvs["JINAAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modrerankerjinaai.Name)
	return d
}

func (d *Compose) WithRerankerNvidia(apiKey string) *Compose {
	d.weaviateEnvs["NVIDIA_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modrerankernvidia.Name)
	return d
}

func (d *Compose) WithRerankerDigitalOcean(apiKey string) *Compose {
	d.weaviateEnvs["DIGITALOCEAN_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modrerankerdigitalocean.Name)
	return d
}

func (d *Compose) WithText2VecNvidia(apiKey string) *Compose {
	d.weaviateEnvs["NVIDIA_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modnvidia.Name)
	return d
}

func (d *Compose) WithText2VecModel2Vec() *Compose {
	d.withModel2Vec = true
	d.enableModules = append(d.enableModules, modmodel2vec.Name)
	return d
}

func (d *Compose) WithText2VecMistral(apiKey string) *Compose {
	d.weaviateEnvs["MISTRAL_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modmistral.Name)
	return d
}

func (d *Compose) WithGenerativeAWS(accessKey, secretKey, sessionToken string) *Compose {
	d.weaviateEnvs["AWS_ACCESS_KEY"] = accessKey
	d.weaviateEnvs["AWS_SECRET_KEY"] = secretKey
	d.weaviateEnvs["AWS_SESSION_TOKEN"] = sessionToken
	d.enableModules = append(d.enableModules, modgenerativeaws.Name)
	return d
}

func (d *Compose) WithGenerativeCohere(apiKey string) *Compose {
	d.weaviateEnvs["COHERE_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativecohere.Name)
	return d
}

func (d *Compose) WithGenerativeFriendliAI(apiKey string) *Compose {
	d.weaviateEnvs["FRIENDLI_TOKEN"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativefriendliai.Name)
	return d
}

func (d *Compose) WithGenerativeGoogle(apiKey string) *Compose {
	d.withGoogleApiKey = apiKey
	d.enableModules = append(d.enableModules, modgenerativegoogle.Name)
	return d
}

func (d *Compose) WithGenerativeAnyscale() *Compose {
	d.enableModules = append(d.enableModules, modgenerativeanyscale.Name)
	return d
}

func (d *Compose) WithGenerativeOllama() *Compose {
	d.withOllamaGenerative = true
	d.enableModules = append(d.enableModules, modgenerativeollama.Name)
	return d
}

func (d *Compose) WithGenerativeAnthropic(apiKey string) *Compose {
	d.weaviateEnvs["ANTHROPIC_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativeanthropic.Name)
	return d
}

func (d *Compose) WithGenerativeContextualAI(apiKey string) *Compose {
	d.weaviateEnvs["CONTEXTUALAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modgenerativecontextualai.Name)
	return d
}

func (d *Compose) WithRerankerContextualAI(apiKey string) *Compose {
	d.weaviateEnvs["CONTEXTUALAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modrerankercontextualai.Name)
	return d
}

func (d *Compose) WithQnAOpenAI() *Compose {
	d.enableModules = append(d.enableModules, modqnaopenai.Name)
	return d
}

func (d *Compose) WithRerankerCohere(apiKey string) *Compose {
	d.weaviateEnvs["COHERE_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modrerankercohere.Name)
	return d
}

func (d *Compose) WithRerankerTypeSafeAI(apiKey string) *Compose {
	d.weaviateEnvs["TYPESAFEAI_APIKEY"] = apiKey
	d.enableModules = append(d.enableModules, modrerankertypesafeai.Name)
	return d
}

func (d *Compose) WithRerankerOpenAI(apiKey, organization string) *Compose {
	d.weaviateEnvs["OPENAI_APIKEY"] = apiKey
	d.weaviateEnvs["OPENAI_ORGANIZATION"] = organization
	d.enableModules = append(d.enableModules, modrerankeropenai.Name)
	return d
}

func (d *Compose) WithRerankerVoyageAI() *Compose {
	d.enableModules = append(d.enableModules, modrerankervoyageai.Name)
	return d
}

func (d *Compose) WithRerankerTransformers() *Compose {
	d.withRerankerTransformers = true
	d.enableModules = append(d.enableModules, RerankerTransformers)
	return d
}

func (d *Compose) WithOllamaVectorizer() *Compose {
	d.withOllamaVectorizer = true
	return d
}

func (d *Compose) WithOllamaGenerative() *Compose {
	d.withOllamaGenerative = true
	return d
}

func (d *Compose) WithWeaviate() *Compose {
	return d.With1NodeCluster()
}

func (d *Compose) WithWeaviateWithAllPorts() *Compose {
	d.With1NodeCluster()
	d.withWeaviateExposeGRPCPort = true
	d.withWeaviateExposeDebugPort = true
	return d
}

func (d *Compose) WithWeaviateWithGRPC() *Compose {
	d.With1NodeCluster()
	d.withWeaviateExposeGRPCPort = true
	return d
}

// WithWeaviateExposeGRPCPort publishes the gRPC port on a cluster that is sized
// separately, which the WithGRPC helpers above cannot do because they pick the
// node count themselves.
func (d *Compose) WithWeaviateExposeGRPCPort() *Compose {
	d.withWeaviateExposeGRPCPort = true
	return d
}

// WithWeaviateExposeRaftPorts publishes the Raft TCP port (8300) and the Raft
// gRPC port (8301) of every Weaviate node, so a test can connect to them from
// the host.
func (d *Compose) WithWeaviateExposeRaftPorts() *Compose {
	d.withWeaviateExposeRaftPorts = true
	return d
}

func (d *Compose) WithMCP() *Compose {
	d.WithWeaviateEnv("MCP_SERVER_ENABLED", "true")
	d.WithWeaviateEnv("MCP_SERVER_WRITE_ACCESS_ENABLED", "true")
	return d
}

func (d *Compose) WithMCPConfigFile(hostPath, containerPath string) *Compose {
	d.weaviateFiles = append(d.weaviateFiles, testcontainers.ContainerFile{
		HostFilePath:      hostPath,
		ContainerFilePath: containerPath,
		FileMode:          0o644,
	})
	d.WithWeaviateEnv("MCP_SERVER_CONFIG_PATH", containerPath)
	return d
}

// WithWeaviateLicense sets LICENSE_KEY so Weaviate-licensed (wl/) features start.
func (d *Compose) WithWeaviateLicense() *Compose {
	return d.WithWeaviateEnv("LICENSE_KEY", TestWeaviateLicenseKey)
}

func (d *Compose) WithWeaviateWithDebugPort() *Compose {
	// Default to 1 node only if no size was set, else this clobbers WithWeaviateCluster(N).
	if !d.withWeaviateCluster {
		d.With1NodeCluster()
	}
	d.withWeaviateExposeDebugPort = true
	return d
}

// WithWeaviateTmpfsData mounts /data as tmpfs (wiped on stop): rm-while-running races open-fd writes that recreate files before SIGKILL.
func (d *Compose) WithWeaviateTmpfsData() *Compose {
	d.withWeaviateTmpfsData = true
	return d
}

func (d *Compose) WithWeaviateCluster(size int) *Compose {
	if size%2 == 0 {
		panic("it's essential for the cluster size to be an odd number to ensure a majority can be achieved for quorum decisions, even if some nodes become unavailable")
	}
	d.withWeaviateCluster = true
	d.withWeaviateClusterSize = size
	return d
}

func (d *Compose) WithWeaviateClusterWithGRPC() *Compose {
	d.With3NodeCluster()
	d.withWeaviateExposeGRPCPort = true
	return d
}

func (d *Compose) WithWeaviateBasicAuth(username, password string) *Compose {
	d.withWeaviateBasicAuth = true
	d.withWeaviateBasicAuthUsername = username
	d.withWeaviateBasicAuthPassword = password
	return d
}

func (d *Compose) WithAdminListAdmins(users ...string) *Compose {
	d.weaviateAdminlistAdminUsers = users
	return d
}

func (d *Compose) WithAdminListUsers(users ...string) *Compose {
	d.weaviateAdminlistReadOnlyUsers = users
	return d
}

func (d *Compose) WithWeaviateEnv(name, value string) *Compose {
	d.weaviateEnvs[name] = value
	return d
}

// WithWeaviateHostGateway adds a "host.docker.internal:host-gateway" entry to
// every Weaviate container, letting container-side clients (e.g. the telemetry
// pusher via TELEMETRY_URL) reach a server bound on the test host. Opt-in, so
// existing tests are unaffected.
//
// Unlike testcontainers HostAccessPorts (which starts a per-container sshd
// sidecar torn down on Stop), this is a plain extra-host entry that survives
// container Stop/Start, so it works with the restart-based tests.
func (d *Compose) WithWeaviateHostGateway() *Compose {
	d.weaviateHostGateway = true
	return d
}

// WithWeaviateDataVolumes mounts a named volume per Weaviate node at its data
// directory, so ReplaceNodeWithEnv can start a new container on the old data.
// When startCluster retries a node start, the retry mounts the volume the
// failed attempt wrote to.
func (d *Compose) WithWeaviateDataVolumes() *Compose {
	d.weaviateDataVolumes = true
	return d
}

// WithWeaviateFiles copies the given files into each Weaviate container
// before it starts. Useful for injecting configuration files such as runtime
// override YAML.
func (d *Compose) WithWeaviateFiles(files ...testcontainers.ContainerFile) *Compose {
	d.weaviateFiles = append(d.weaviateFiles, files...)
	return d
}

func (d *Compose) WithMockOIDC() *Compose {
	d.withMockOIDC = true
	return d
}

func (d *Compose) WithMockOIDCWithCertificate() *Compose {
	d.withMockOIDCWithCertificate = true
	return d
}

// WithMockOIDCNamespacedUsers preseeds mockoidc with users that pass
// OIDC classification on a namespace-enabled cluster
// (oidc-namespaced-customer1, oidc-namespaced-customer2, oidc-global).
func (d *Compose) WithMockOIDCNamespacedUsers() *Compose {
	d.withMockOIDCNamespacedUsers = true
	return d
}

func (d *Compose) WithApiKey() *Compose {
	d.withWeaviateApiKey = true
	return d
}

func (d *Compose) WithUserApiKey(username, key string) *Compose {
	if !d.withWeaviateApiKey {
		panic("RBAC is not enabled. Chain .WithRBAC() first")
	}
	d.weaviateApiKeyUsers = append(d.weaviateApiKeyUsers, ApiKeyUser{
		Username: username,
		Key:      key,
	})
	return d
}

func (d *Compose) WithRBAC() *Compose {
	d.withWeaviateRbac = true
	return d
}

func (d *Compose) WithDbUsers() *Compose {
	d.withWeaviateDbUsers = true
	return d
}

// WithNamespaces enables NAMESPACES_ENABLED on the Weaviate container and
// disables GraphQL, which Config.Validate requires whenever namespaces are on.
// Config.Validate also requires RBAC on namespace-enabled clusters, so callers
// that need a bootable NS cluster must pair this with WithRBAC()/WithRbacRoots().
// This helper does not auto-enable RBAC. Each node gets the key in
// WEAVIATE_LICENSE_KEY as LICENSE_KEY unless the test sets its own, and Start
// fails if WEAVIATE_LICENSE_KEY is unset.
func (d *Compose) WithNamespaces() *Compose {
	d.withWeaviateNamespaces = true
	return d
}

// WithLicenseKeyFile gives each node the key in WEAVIATE_LICENSE_KEY through
// LICENSE_KEY_FILE instead of LICENSE_KEY. SetLicenseKeyFileAt replaces the key a node reads
// when it next restarts.
func (d *Compose) WithLicenseKeyFile() *Compose {
	d.withLicenseKeyFile = true
	d.weaviateEnvs["LICENSE_KEY_FILE"] = licenseKeyFilePath
	return d
}

// containerFiles returns the files startWeaviate copies into a node. The
// license key file gets a new reader per call, because testcontainers drains
// a reader on the first copy and a retried or second node would get no key.
func (d *Compose) containerFiles() []testcontainers.ContainerFile {
	if !d.withLicenseKeyFile {
		return d.weaviateFiles
	}
	return append(slices.Clone(d.weaviateFiles), testcontainers.ContainerFile{
		Reader:            strings.NewReader(d.licenseKey),
		ContainerFilePath: licenseKeyFilePath,
		FileMode:          0o644,
	})
}

func (d *Compose) WithRbacRoots(usernames ...string) *Compose {
	if !d.withWeaviateRbac {
		panic("RBAC is not enabled. Chain .WithRBAC() first")
	}
	d.weaviateRbacRoots = append(d.weaviateRbacRoots, usernames...)
	return d
}

func (d *Compose) WithRbacRootGroups(groups ...string) *Compose {
	if !d.withWeaviateRbac {
		panic("RBAC is not enabled. Chain .WithRBAC() first")
	}
	d.weaviateRbacRootGroups = append(d.weaviateRbacRootGroups, groups...)
	return d
}

func (d *Compose) WithRbacViewerGroups(groups ...string) *Compose {
	if !d.withWeaviateRbac {
		panic("RBAC is not enabled. Chain .WithRBAC() first")
	}
	d.weaviateRbacViewerGroups = append(d.weaviateRbacViewerGroups, groups...)
	return d
}

func (d *Compose) WithRbacViewers(usernames ...string) *Compose {
	if !d.withWeaviateRbac {
		panic("RBAC is not enabled. Chain .WithRBAC() first")
	}
	d.weaviateRbacViewers = append(d.weaviateRbacViewers, usernames...)
	return d
}

func (d *Compose) WithoutWeaviateEnvs(names ...string) *Compose {
	for _, name := range names {
		d.removeEnvs[name] = struct{}{}
	}
	return d
}

func (d *Compose) WithAutoschema() *Compose {
	d.withAutoschema = true
	return d
}

func (d *Compose) Start(ctx context.Context) (*DockerCompose, error) {
	// Read the license key before anything starts, so a missing key leaves no
	// network behind.
	if d.withWeaviateNamespaces || d.withLicenseKeyFile {
		key, err := LicenseKey()
		if err != nil {
			return nil, err
		}
		d.licenseKey = key
	}
	// Telemetry is off by default so nothing reaches the real endpoint. Setting
	// TELEMETRY_URL opts in and redirects every payload to that sink. An explicit
	// DISABLE_TELEMETRY (either value) always wins.
	if _, ok := d.weaviateEnvs["DISABLE_TELEMETRY"]; !ok {
		if d.weaviateEnvs["TELEMETRY_URL"] != "" {
			d.weaviateEnvs["DISABLE_TELEMETRY"] = "false"
		} else {
			d.weaviateEnvs["DISABLE_TELEMETRY"] = "true"
		}
	}
	// Each cluster gets its own subnet (10.<octet>.0.0/16). Two networks can
	// still draw the same random octet — including several within one test
	// binary — so re-roll and retry when Docker reports an overlap.
	newNet := func() (*testcontainers.DockerNetwork, error) {
		return tescontainersnetwork.New(
			ctx,
			tescontainersnetwork.WithAttachable(),
			tescontainersnetwork.WithIPAM(&dockernetwork.IPAM{
				Config: []dockernetwork.IPAMConfig{
					{
						Subnet:  netip.MustParsePrefix(subnetForOctet(d.netOctet)),
						Gateway: netip.MustParseAddr(gatewayForOctet(d.netOctet)),
					},
				},
			}),
		)
	}
	d.netOctet = pickNetOctet()
	network, err := newNet()
	for retries := 0; err != nil && retries < 9 && strings.Contains(err.Error(), "overlaps"); retries++ {
		d.netOctet = pickNetOctet()
		network, err = newNet()
	}
	if err != nil {
		return nil, errors.Wrapf(err, "connecting to network")
	}

	networkName := network.Name

	envSettings := make(map[string]string)
	envSettings["network"] = networkName
	envSettings["DISABLE_TELEMETRY"] = "true"
	containers := []*DockerContainer{}
	if d.withMinIO {
		container, err := startMinIO(ctx, networkName, d.netOctet, d.withBackendS3Buckets)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", MinIO)
		}
		containers = append(containers, container)

		if d.withBackendS3 {
			if d.withBackupS3Bucket != "" {
				envSettings["BACKUP_S3_BUCKET"] = d.withBackupS3Bucket
			}

			if d.withOffloadS3Bucket != "" {
				envSettings["OFFLOAD_S3_BUCKET"] = d.withOffloadS3Bucket
				envSettings["OFFLOAD_S3_BUCKET_AUTO_CREATE"] = "true"
			}

			for k, v := range container.envSettings {
				envSettings[k] = v
			}
		}
	}
	if d.withGCS {
		container, err := startGCS(ctx, networkName)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", GCS)
		}
		containers = append(containers, container)
		if d.withBackendGCS {
			for k, v := range container.envSettings {
				envSettings[k] = v
			}
			envSettings["BACKUP_GCS_BUCKET"] = d.withBackendGCSBucket
		}
	}
	if d.withAzurite {
		container, err := startAzurite(ctx, networkName)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", Azurite)
		}
		containers = append(containers, container)
		if d.withBackendAzure {
			for k, v := range container.envSettings {
				envSettings[k] = v
			}
			envSettings["BACKUP_AZURE_CONTAINER"] = d.withBackendAzureContainer
		}
	}
	if d.withBackendFilesystem {
		envSettings["BACKUP_FILESYSTEM_PATH"] = "/tmp/backups"
	}
	if d.withModel2Vec {
		image := os.Getenv(envTestText2vecModel2VecImage)
		container, err := startT2VModel2Vec(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", Text2VecModel2Vec)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withTransformers {
		image := os.Getenv(envTestText2vecTransformersImage)
		if d.withTransformersImage != "" {
			image = d.withTransformersImage
		}
		container, err := startT2VTransformers(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", Text2VecTransformers)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withContextionary {
		image := os.Getenv(envTestText2vecContextionaryImage)
		container, err := startT2VContextionary(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", Text2VecContextionary)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withOllamaVectorizer {
		container, err := startOllamaVectorizer(ctx, networkName)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", OllamaVectorizer)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withOllamaGenerative {
		container, err := startOllamaGenerative(ctx, networkName)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", OllamaGenerative)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withQnATransformers {
		image := os.Getenv(envTestQnATransformersImage)
		container, err := startQnATransformers(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", QnATransformers)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withSUMTransformers {
		image := os.Getenv(envTestSUMTransformersImage)
		container, err := startSUMTransformers(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", SUMTransformers)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withCLIP {
		image := os.Getenv(envTestMulti2VecCLIPImage)
		container, err := startM2VClip(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", Multi2VecCLIP)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withGoogleApiKey != "" {
		envSettings["GOOGLE_APIKEY"] = d.withGoogleApiKey
	}
	if d.withBind {
		image := os.Getenv(envTestMulti2VecBindImage)
		container, err := startM2VBind(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", Multi2VecBind)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withImg2Vec {
		image := os.Getenv(envTestImg2VecNeuralImage)
		container, err := startI2VNeural(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", Img2VecNeural)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withRerankerTransformers {
		image := os.Getenv(envTestRerankerTransformersImage)
		container, err := startRerankerTransformers(ctx, networkName, image)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", RerankerTransformers)
		}
		for k, v := range container.envSettings {
			envSettings[k] = v
		}
		containers = append(containers, container)
	}
	if d.withMockOIDC || d.withMockOIDCWithCertificate {
		var certificate, certificateKey string
		if d.withMockOIDCWithCertificate {
			// Generate certifcate and certificate's private key
			certificate, certificateKey, err = GenerateCertificateAndKey(MockOIDC)
			if err != nil {
				return nil, errors.Wrapf(err, "cannot generate mock certificates for %s", MockOIDC)
			}
		}
		image := os.Getenv(envTestMockOIDCImage)
		preseedMode := ""
		if d.withMockOIDCNamespacedUsers {
			preseedMode = "namespaces"
		}
		container, err := startMockOIDC(ctx, networkName, image, certificate, certificateKey, preseedMode)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", MockOIDC)
		}
		for k, v := range container.envSettings {
			if k == "AUTHENTICATION_OIDC_CERTIFICATE" && envSettings[k] != "" {
				// allow to pass some other certificate using WithWeaviateEnv method
				continue
			}
			envSettings[k] = v
		}
		containers = append(containers, container)
		helperImage := os.Getenv(envTestMockOIDCHelperImage)
		helperContainer, err := startMockOIDCHelper(ctx, networkName, helperImage, certificate)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", MockOIDCHelper)
		}
		containers = append(containers, helperContainer)
	}

	if d.withWeaviateCluster {
		cs, err := d.startCluster(ctx, d.withWeaviateClusterSize, envSettings)
		for _, c := range cs {
			if c != nil {
				containers = append(containers, c)
			}
		}
		return &DockerCompose{network: network, netOctet: d.netOctet, containers: containers, dataVolumes: d.weaviateDataVolumes}, err
	}

	if d.withSecondWeaviate {
		image := os.Getenv(envTestWeaviateImage)
		hostname := SecondWeaviate
		secondWeaviateSettings := envSettings
		// Ensure second weaviate doesn't get cluster settings from the first cluster if any.
		delete(secondWeaviateSettings, "CLUSTER_HOSTNAME")
		delete(secondWeaviateSettings, "CLUSTER_GOSSIP_BIND_PORT")
		delete(secondWeaviateSettings, "CLUSTER_DATA_BIND_PORT")
		delete(secondWeaviateSettings, "CLUSTER_JOIN")
		for k, v := range d.weaviateEnvs {
			envSettings[k] = v
		}
		delete(secondWeaviateSettings, "RAFT_PORT")
		delete(secondWeaviateSettings, "RAFT_INTERNAL_PORT")
		delete(secondWeaviateSettings, "RAFT_JOIN")
		container, err := startWeaviate(ctx, d.enableModules, envSettings, networkName, d.netOctet, image, hostname, d.withWeaviateExposeGRPCPort, d.withWeaviateExposeDebugPort, d.withWeaviateExposeRaftPorts, d.withWeaviateTmpfsData, "/v1/.well-known/ready", d.containerFiles(), d.weaviateHostGateway, d.weaviateDataVolumes)
		if err != nil {
			return nil, errors.Wrapf(err, "start %s", hostname)
		}
		containers = append(containers, container)
		if err != nil {
			return &DockerCompose{network: network, netOctet: d.netOctet, containers: containers, dataVolumes: d.weaviateDataVolumes}, errors.Wrapf(err, "start %s", hostname)
		}
	}

	return &DockerCompose{network: network, netOctet: d.netOctet, containers: containers, dataVolumes: d.weaviateDataVolumes}, nil
}

func (d *Compose) With1NodeCluster() *Compose {
	d.withWeaviateCluster = true
	d.withWeaviateClusterSize = 1
	return d
}

func (d *Compose) With3NodeCluster() *Compose {
	d.withWeaviateCluster = true
	d.withWeaviateExposeDebugPort = true
	d.withWeaviateClusterSize = 3
	return d
}

func (d *Compose) startCluster(ctx context.Context, size int, settings map[string]string) ([]*DockerContainer, error) {
	if size == 0 || size > 3 {
		return nil, fmt.Errorf("weaviate cluster of %d nodes not supported, 1 to 3", size)
	}
	for k, v := range d.weaviateEnvs {
		settings[k] = v
	}

	for k := range d.removeEnvs {
		delete(settings, k)
	}

	raft_join := Weaviate0 + "," + Weaviate1 + "," + Weaviate2
	if size == 1 {
		raft_join = Weaviate0
	} else if size == 2 {
		raft_join = Weaviate0 + "," + Weaviate1
	}

	cs := make([]*DockerContainer, size)
	image := os.Getenv(envTestWeaviateImage)
	networkName := settings["network"]
	// Start already resolves DISABLE_TELEMETRY; default it only if unset.
	if _, ok := settings["DISABLE_TELEMETRY"]; !ok {
		settings["DISABLE_TELEMETRY"] = "true"
	}
	settings["DEBUG_ENDPOINTS_ENABLED"] = "true"
	if d.withWeaviateBasicAuth {
		settings["CLUSTER_BASIC_AUTH_USERNAME"] = d.withWeaviateBasicAuthUsername
		settings["CLUSTER_BASIC_AUTH_PASSWORD"] = d.withWeaviateBasicAuthPassword
	}
	if len(d.weaviateAdminlistAdminUsers) > 0 {
		settings["AUTHORIZATION_ADMINLIST_ENABLED"] = "true"
		settings["AUTHORIZATION_ADMINLIST_USERS"] = strings.Join(d.weaviateAdminlistAdminUsers, ",")
		if len(d.weaviateAdminlistReadOnlyUsers) > 0 {
			settings["AUTHORIZATION_ADMINLIST_READONLY_USERS"] = strings.Join(d.weaviateAdminlistReadOnlyUsers, ",")
		}
	}

	if d.withWeaviateApiKey {
		usernames := make([]string, 0, len(d.weaviateApiKeyUsers))
		keys := make([]string, 0, len(d.weaviateApiKeyUsers))

		for _, user := range d.weaviateApiKeyUsers {
			usernames = append(usernames, user.Username)
			keys = append(keys, user.Key)
		}
		if len(keys) > 0 {
			settings["AUTHENTICATION_APIKEY_ALLOWED_KEYS"] = strings.Join(keys, ",")
			settings["AUTHENTICATION_APIKEY_ENABLED"] = "true"
		}
		if len(usernames) > 0 {
			settings["AUTHENTICATION_APIKEY_USERS"] = strings.Join(usernames, ",")
			settings["AUTHENTICATION_APIKEY_ENABLED"] = "true"
		}
	}

	if d.withWeaviateRbac {
		settings["AUTHORIZATION_RBAC_ENABLED"] = "true"
		settings["AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED"] = "false" // incompatible

		if len(d.weaviateRbacRoots) > 0 {
			settings["AUTHORIZATION_RBAC_ROOT_USERS"] = strings.Join(d.weaviateRbacRoots, ",")
		}
		if len(d.weaviateRbacViewers) > 0 {
			settings["AUTHORIZATION_VIEWER_USERS"] = strings.Join(d.weaviateRbacViewers, ",")
		}

		if len(d.weaviateRbacRootGroups) > 0 {
			settings["AUTHORIZATION_RBAC_ROOT_GROUPS"] = strings.Join(d.weaviateRbacRootGroups, ",")
		}
		if len(d.weaviateRbacViewerGroups) > 0 {
			settings["AUTHORIZATION_RBAC_READONLY_GROUPS"] = strings.Join(d.weaviateRbacViewerGroups, ",")
		}

	}

	if d.withWeaviateDbUsers {
		settings["AUTHENTICATION_DB_USERS_ENABLED"] = "true"
	}

	if d.withWeaviateNamespaces {
		settings["NAMESPACES_ENABLED"] = "true"
		settings["DISABLE_GRAPHQL"] = "true"
		// A namespace create without home_nodes picks this many home nodes.
		settings["REPLICATION_MAXIMUM_FACTOR"] = "3"
		// Tight cleanup tick for acceptance: deletion tests poll for the
		// 404 that arrives once the leader has finished tearing down the
		// namespace's classes, aliases, and users.
		settings["NAMESPACE_CLEANUP_INTERVAL"] = "1s"
		// A test's own key wins, and Weaviate refuses to start with both
		// LICENSE_KEY and LICENSE_KEY_FILE set.
		_, hasKey := settings["LICENSE_KEY"]
		_, hasKeyFile := settings["LICENSE_KEY_FILE"]
		if !hasKey && !hasKeyFile {
			settings["LICENSE_KEY"] = d.licenseKey
		}
	}

	if d.withAutoschema {
		settings["AUTOSCHEMA_ENABLED"] = "true"
	}

	settings["RAFT_PORT"] = "8300"
	settings["RAFT_INTERNAL_RPC_PORT"] = "8301"
	settings["RAFT_JOIN"] = raft_join
	settings["RAFT_BOOTSTRAP_EXPECT"] = strconv.Itoa(d.withWeaviateClusterSize)

	// first node
	config1 := copySettings(settings)
	config1["CLUSTER_HOSTNAME"] = Weaviate0
	config1["CLUSTER_GOSSIP_BIND_PORT"] = "7100"
	config1["CLUSTER_DATA_BIND_PORT"] = "7101"
	// Cluster startup mimics k8s behavior: all pods start concurrently, become
	// "live" quickly (process running, ports listening), then become "ready"
	// only after Raft quorum is established. This is critical because Raft
	// bootstrap requires all RAFT_BOOTSTRAP_EXPECT nodes to be running — if we
	// waited for weaviate-0 to be fully "ready" before starting weaviate-1/weaviate-2, we'd
	// deadlock since readiness requires quorum which requires all nodes.
	//
	// Phase 1: Start all nodes concurrently with liveness-only wait (live endpoint).
	// Phase 2: After all nodes are live, wait for readiness on each (ready endpoint).

	// Liveness endpoint: process is running, can accept memberlist joins.
	livenessEndpoint := "/v1/.well-known/live"

	// Readiness endpoint: Raft quorum formed, API fully serving.
	readinessEndpointFunc := func(hostname string) string {
		if slices.Contains(strings.Split(settings["MAINTENANCE_NODES"], ","), hostname) {
			return "/v1/.well-known/live"
		}
		return "/v1/.well-known/ready"
	}

	// startNodeWithRetry wraps startWeaviate with retry logic, mimicking k8s
	// pod restart behavior. If a node crashes on startup (e.g. memberlist join
	// fails because another node isn't listening yet), it retries instead of
	// failing permanently.
	const maxRetries = 3
	const perAttemptTimeout = 90 * time.Second
	const readinessTimeout = 120 * time.Second

	startNodeWithRetry := func(cfg map[string]string, hostname string) (*DockerContainer, error) {
		var lastErr error
		for attempt := 0; attempt <= maxRetries; attempt++ {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("startCluster[%s]: caller context expired before attempt %d (caller ctx: %w)",
					hostname, attempt+1, ctx.Err())
			}
			attemptCtx, cancel := context.WithTimeout(context.Background(), perAttemptTimeout)
			c, err := startWeaviate(attemptCtx, d.enableModules,
				cfg, networkName, d.netOctet, image, hostname, d.withWeaviateExposeGRPCPort, d.withWeaviateExposeDebugPort, d.withWeaviateExposeRaftPorts, d.withWeaviateTmpfsData, livenessEndpoint, d.containerFiles(), d.weaviateHostGateway, d.weaviateDataVolumes)
			cancel()
			if err == nil {
				if attempt > 0 {
					fmt.Printf("startCluster[%s]: recovered on attempt %d/%d\n",
						hostname, attempt+1, maxRetries+1)
				}
				return c, nil
			}
			if errors.Is(err, errNodePanicked) {
				return nil, fmt.Errorf("startCluster[%s]: %w", hostname, err)
			}
			lastErr = err
			if attempt < maxRetries {
				fmt.Printf("startCluster[%s]: liveness failed (attempt %d/%d, timeout=%s): %v — retrying\n",
					hostname, attempt+1, maxRetries+1, perAttemptTimeout, err)
			}
		}
		return nil, fmt.Errorf("startCluster[%s]: all %d liveness attempts failed (timeout=%s each): %w",
			hostname, maxRetries+1, perAttemptTimeout, lastErr)
	}

	// Phase 1: Start all nodes concurrently — each blocks until live.
	// Static IPs are derived from hostnames via StaticIPForHostname.
	eg := errgroup.Group{}

	eg.Go(func() (err error) {
		cs[0], err = startNodeWithRetry(config1, Weaviate0)
		return err
	})

	if size > 1 {
		config2 := copySettings(settings)
		config2["CLUSTER_HOSTNAME"] = Weaviate1
		config2["CLUSTER_GOSSIP_BIND_PORT"] = "7102"
		config2["CLUSTER_DATA_BIND_PORT"] = "7103"
		config2["CLUSTER_JOIN"] = fmt.Sprintf("%s:7100", Weaviate0)
		eg.Go(func() (err error) {
			cs[1], err = startNodeWithRetry(config2, Weaviate1)
			return err
		})
	}

	if size > 2 {
		config3 := copySettings(settings)
		config3["CLUSTER_HOSTNAME"] = Weaviate2
		config3["CLUSTER_GOSSIP_BIND_PORT"] = "7104"
		config3["CLUSTER_DATA_BIND_PORT"] = "7105"
		config3["CLUSTER_JOIN"] = fmt.Sprintf("%s:7100", Weaviate0)
		eg.Go(func() (err error) {
			cs[2], err = startNodeWithRetry(config3, Weaviate2)
			return err
		})
	}

	if err := eg.Wait(); err != nil {
		return cs, fmt.Errorf("startCluster phase 1 (liveness): %w", err)
	}

	// Phase 2: All nodes are live. Wait for each to become ready (Raft quorum
	// formed, API serving). This runs concurrently since readiness depends on
	// the cluster converging, not on individual node ordering.
	readyEg := errgroup.Group{}
	for i := 0; i < size; i++ {
		c := cs[i]
		if c == nil {
			continue
		}
		hostname := []string{Weaviate0, Weaviate1, Weaviate2}[i]
		readyEg.Go(func() error {
			readyCtx, cancel := context.WithTimeout(context.Background(), readinessTimeout)
			defer cancel()
			endpoint := readinessEndpointFunc(hostname)
			if err := wait.ForHTTP(endpoint).
				WithPort("8080/tcp").
				WaitUntilReady(readyCtx, c.container); err != nil {
				return fmt.Errorf("startCluster[%s]: readiness check failed (endpoint=%s, timeout=%s): %w",
					hostname, endpoint, readinessTimeout, err)
			}
			return nil
		})
	}

	if err := readyEg.Wait(); err != nil {
		return cs, fmt.Errorf("startCluster phase 2 (readiness): %w", err)
	}

	return cs, nil
}

func copySettings(s map[string]string) map[string]string {
	copy := make(map[string]string, len(s))
	for k, v := range s {
		copy[k] = v
	}
	return copy
}
