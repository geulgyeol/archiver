package main

import (
	"archive/zip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/akamensky/argparse"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const HTML_STORAGE_PAGE_SIZE = 100_000

type HTMLStorageFile struct {
	Name      string `json:"name"`
	Path      string `json:"path"`
	Size      int64  `json:"size"`
	CreatedAt string `json:"createdAt"`
}

type HTMLStorageFileContent struct {
	Content string `json:"content"`
	Path    string `json:"path"`
}

type File struct {
	Name      string `json:"name"`
	Path      string `json:"path"`
	Size      int64  `json:"size"`
	CreatedAt int64  `json:"createdAt"`
}

func (f *HTMLStorageFile) ToFile() (*File, error) {
	createdAtTime, err := time.Parse(time.RFC3339, f.CreatedAt)
	if err != nil {
		return nil, err
	}
	strippedPath, _ := strings.CutPrefix(f.Path, "/")
	return &File{
		Name:      f.Name,
		Path:      strippedPath,
		Size:      f.Size,
		CreatedAt: createdAtTime.Unix(),
	}, nil
}

type HTMLStorageListResponse struct {
	Files      []HTMLStorageFile `json:"files"`
	Page       int               `json:"page"`
	PageSize   int               `json:"pageSize"`
	TotalFiles int64             `json:"total"`
}

func InitS3Client(region, endpoint, accessKey, secretKey string) (*s3.Client, error) {
	creds := credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")
	conf, err := config.LoadDefaultConfig(context.TODO(), config.WithCredentialsProvider(creds), config.WithRegion(region))
	if err != nil {
		return nil, err
	}

	client := s3.NewFromConfig(conf, func(o *s3.Options) {
		o.BaseEndpoint = &endpoint
	})
	return client, nil
}

func ListObjects(client *s3.Client, bucket string) ([]string, error) {
	var objectKeys []string
	paginator := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
		Bucket: &bucket,
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(context.TODO())
		if err != nil {
			return nil, err
		}
		for _, obj := range page.Contents {
			objectKeys = append(objectKeys, *obj.Key)
		}
	}

	return objectKeys, nil
}

func PutObject(client *s3.Client, bucket, key string, data []byte) error {
	_, err := client.PutObject(context.TODO(), &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    &key,
		Body:   strings.NewReader(string(data)),
	})
	return err
}

func ListHTMLFiles(endpoint, oauth2Token string) ([]File, error) {
	var allFiles []File
	cursor := ""

	for {
		url := fmt.Sprintf("%s/files?pageSize=%d", endpoint, HTML_STORAGE_PAGE_SIZE)
		if cursor != "" {
			url = fmt.Sprintf("%s&cursor=%s", url, strings.ReplaceAll(cursor, " ", "%20"))
		}

		req, err := http.NewRequest("GET", url, nil)
		if err != nil {
			return nil, err
		}
		if oauth2Token != "" {
			req.AddCookie(&http.Cookie{Name: "_oauth2_proxy", Value: oauth2Token})
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}

		bodyBytes, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}

		var listResponse struct {
			Files      []HTMLStorageFile `json:"files"`
			NextCursor string            `json:"nextCursor"`
		}
		err = json.Unmarshal(bodyBytes, &listResponse)
		if err != nil {
			fmt.Printf("Error decoding response: %v. Body: %s\n", err, string(bodyBytes))
			return nil, err
		}

		for _, htmlFile := range listResponse.Files {
			file, err := htmlFile.ToFile()
			if err != nil {
				return nil, err
			}
			allFiles = append(allFiles, *file)
		}
		fmt.Printf("Fetched %d HTML files, total so far: %d. Next cursor: %s\n", len(listResponse.Files), len(allFiles), listResponse.NextCursor)

		if listResponse.NextCursor == "" {
			break
		}
		cursor = listResponse.NextCursor
	}

	return allFiles, nil
}

const TIME_LAYOUT = "2006/01/02"

func ParseDate(dateStr string) (time.Time, error) {
	parsedTime, err := time.Parse(TIME_LAYOUT, dateStr[5:15])
	if err != nil {
		return time.Time{}, err
	}
	return parsedTime, nil
}

func FormatDate(t time.Time) string {
	return t.Format(TIME_LAYOUT)
}

func GetArchiveChunkName(t time.Time) string {
	return fmt.Sprintf("%s_archive.zst", FormatDate(t))
}

func FindFirstChunkToArchhive(objects []string, firstDate time.Time) (time.Time, error) {
	lookingDate := firstDate
	now := time.Now()

	for now.Compare(lookingDate) >= 0 {
		chunkName := GetArchiveChunkName(lookingDate)
		found := false
		for _, i := range objects {
			if i == chunkName {
				found = true
				break
			}
		}

		if !found {
			return lookingDate, nil
		}

		lookingDate = lookingDate.AddDate(0, 0, 1)
	}

	return time.Time{}, fmt.Errorf("there's no chunk to archive")
}

func GetFile(endpoint, oauth2Token, filePath string) (HTMLStorageFileContent, error) {
	path, _ := strings.CutPrefix(strings.ReplaceAll(filePath, " ", "%20"), "data/")
	url := fmt.Sprintf("%s/files/%s?decompress=false", endpoint, path)
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return HTMLStorageFileContent{}, err
	}
	if oauth2Token != "" {
		req.AddCookie(&http.Cookie{Name: "_oauth2_proxy", Value: oauth2Token})
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return HTMLStorageFileContent{}, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return HTMLStorageFileContent{}, err
	}

	var fileContent HTMLStorageFileContent
	err = json.Unmarshal(bodyBytes, &fileContent)
	if err != nil {
		return HTMLStorageFileContent{}, err
	}
	return fileContent, nil
}

func main() {
	// set default http client timeout to 1 minute
	http.DefaultClient.Timeout = 2 * time.Minute

	parser := argparse.NewParser("geulgyeol-archiver", "A HTML archiver that supports S3-like storage for Geulgyeol.")

	// dataPath := parser.String("d", "data-path", &argparse.Options{Default: "/data", Help: "Path to store HTML files"})
	// zstdDictionaryPath := parser.String("z", "zstd-dictionary", &argparse.Options{Default: "./zstd_dict", Help: "Path to Zstd dictionary file"})

	s3Endpoint := parser.String("e", "s3-endpoint", &argparse.Options{Required: true, Help: "S3 endpoint URL"})
	s3Region := parser.String("r", "s3-region", &argparse.Options{Default: "auto", Help: "S3 region"})
	s3AccessKey := parser.String("a", "s3-access-key", &argparse.Options{Required: true, Help: "S3 access key"})
	s3SecretKey := parser.String("s", "s3-secret-key", &argparse.Options{Required: true, Help: "S3 secret key"})
	s3Bucket := parser.String("b", "s3-bucket", &argparse.Options{Required: true, Help: "S3 bucket name"})
	htmlStorageEndpoint := parser.String("p", "html-storage-endpoint", &argparse.Options{Default: "http://html-storage.default.svc.cluster.local", Help: "HTML storage server endpoint"})
	oauth2Token := parser.String("o", "oauth2-token", &argparse.Options{Default: "", Help: "OAuth2 token for HTML storage server authentication, for local testing only"})

	err := parser.Parse(os.Args)
	if err != nil {
		panic(err)
	}

	client, err := InitS3Client(*s3Region, *s3Endpoint, *s3AccessKey, *s3SecretKey)
	if err != nil {
		panic(err)
	}

	// test listing objects
	objects, err := ListObjects(client, *s3Bucket)
	if err != nil {
		panic(err)
	}
	for _, objKey := range objects {
		println("Object Key:", objKey)
	}

	// test listing HTML files
	var files []File
	for attempt := 1; attempt <= 5; attempt++ {
		files, err = ListHTMLFiles(*htmlStorageEndpoint, *oauth2Token)
		if err == nil {
			break
		}
		fmt.Printf("Attempt %d failed: %v\n", attempt, err)
		if attempt < 5 {
			fmt.Println("Retrying in 5 minutes...")
			time.Sleep(5 * time.Minute)
		}
	}
	if err != nil {
		panic(err)
	}

	// sort by timestamp ascending
	sort.Slice(files, func(i, j int) bool {
		return files[i].CreatedAt < files[j].CreatedAt
	})

	// sort by date due to the mismatch between CreatedAt and date in path created during the zstd migration
	sort.Slice(files, func(i, j int) bool {
		dateI, errI := ParseDate(files[i].Path)
		dateJ, errJ := ParseDate(files[j].Path)
		if errI != nil || errJ != nil {
			return false
		}
		return dateI.Before(dateJ)
	})

	// show files head
	for i, file := range files[0:10] {
		fmt.Printf("File %d: Name=%s, Path=%s, Size=%d, CreatedAt=%d\n", i, file.Name, file.Path, file.Size, file.CreatedAt)
	}

	firstDate, err := ParseDate(files[0].Path)
	if err != nil {
		panic(err)
	}
	fmt.Println("First HTML file date:", firstDate.String())

	chunkToArchive, err := FindFirstChunkToArchhive(objects, firstDate)
	if err != nil {
		panic(err)
	}

	fmt.Printf("%s\n", &chunkToArchive)

	// find all target files to archive. since files are sorted by date, we can stop when we reach a file with date >= chunkToArchive + 1 day
	left := chunkToArchive
	right := chunkToArchive.AddDate(0, 0, 1)

	var targetFiles []File
	for _, file := range files {
		fileDate, err := ParseDate(file.Path)
		if err != nil {
			panic(err)
		}
		if fileDate.Compare(left) < 0 {
			continue
		}
		if fileDate.Compare(right) >= 0 {
			break
		}

		targetFiles = append(targetFiles, file)
	}

	fmt.Printf("Found %d target files to archive for chunk %s\n", len(targetFiles), GetArchiveChunkName(chunkToArchive))

	// fetch target files' content and save to local firstly
	filePaths := make([]string, len(targetFiles))
	for i, file := range targetFiles {
		filePaths[i] = file.Path
	}

	taskChannel := make(chan string, len(filePaths))
	resultChannel := make(chan HTMLStorageFileContent, len(filePaths))
	errorChannel := make(chan error, len(filePaths))
	workerCount := 256

	for i := 0; i < workerCount; i++ {
		go func() {
			for filePath := range taskChannel {
				fileContent, err := GetFile(*htmlStorageEndpoint, *oauth2Token, filePath)
				if err != nil {
					errorChannel <- err
					continue
				}
				resultChannel <- fileContent
			}
		}()
	}

	for _, filePath := range filePaths {
		taskChannel <- filePath
	}

	close(taskChannel)

	for i := 0; i < len(filePaths); i++ {
		select {
		case err := <-errorChannel:
			fmt.Printf("Error fetching file: %v\n", err)
		case fileContent := <-resultChannel:
			// save to dir
			fmt.Printf("Fetched file: %s (%d, %.3f%%)\n", fileContent.Path, i+1, float64(i+1)/float64(len(filePaths))*100)
			onlyName := strings.Split(fileContent.Path, "/")
			if len(onlyName) > 1 {
				onlyName = onlyName[len(onlyName)-1:]
			}
			// decode base64 content
			decodedContent, err := base64.StdEncoding.DecodeString(fileContent.Content)
			if err != nil {
				fmt.Printf("Error decoding base64 content for file %s: %v\n", onlyName[0], err)
				continue
			}

			err = os.WriteFile("./dir/"+onlyName[0], decodedContent, 0644)
			if err != nil {
				fmt.Printf("Error saving file %s: %v\n", onlyName[0], err)
			}
		}
	}

	// then create zip archive
	zipFileName := GetArchiveChunkName(chunkToArchive)
	zipFile, err := os.Create(zipFileName)
	if err != nil {
		panic(err)
	}

	zipWriter := zip.NewWriter(zipFile)
	for _, file := range targetFiles {
		onlyName := strings.Split(file.Path, "/")
		if len(onlyName) > 1 {
			onlyName = onlyName[len(onlyName)-1:]
		}
		fileToZip, err := os.Open("./dir/" + onlyName[0])
		if err != nil {
			fmt.Printf("Error opening file %s for zipping: %v\n", onlyName[0], err)
			continue
		}
		defer fileToZip.Close()
		info, err := fileToZip.Stat()
		if err != nil {
			fmt.Printf("Error stating file %s for zipping: %v\n", onlyName[0], err)
			continue
		}
		header, err := zip.FileInfoHeader(info)
		if err != nil {
			fmt.Printf("Error creating zip header for file %s: %v\n", onlyName[0], err)
			continue
		}
		header.Name = onlyName[0]
		writer, err := zipWriter.CreateHeader(header)
		if err != nil {
			fmt.Printf("Error creating zip writer for file %s: %v\n", onlyName[0], err)
			continue
		}
		_, err = io.Copy(writer, fileToZip)
		if err != nil {
			fmt.Printf("Error writing file %s to zip: %v\n", onlyName[0], err)
			continue
		}
	}

	err = zipWriter.Close()
	if err != nil {
		panic(err)
	}

	fmt.Printf("Created zip archive: %s\n", zipFileName)

	// finally, upload zip archive to S3
	zipData, err := os.ReadFile(zipFileName)
	if err != nil {
		panic(err)
	}

	err = PutObject(client, *s3Bucket, zipFileName, zipData)
	if err != nil {
		panic(err)
	}

	fmt.Printf("Uploaded zip archive %s to S3 bucket %s\n", zipFileName, *s3Bucket)
}
