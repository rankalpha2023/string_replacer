package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

type Config struct {
	RootDir    string
	SearchStr  string
	ReplaceStr string
	Workers    int
	DryRun     bool
	Verbose    bool
}

type Result struct {
	FileProcessed int32
	FilesFound    int32
	Matches       int32
	Errors        int32
}

func main() {
	var config Config
	
	flag.StringVar(&config.RootDir, "dir", ".", "Root directory to search")
	flag.StringVar(&config.SearchStr, "search", "", "String to search for (case-sensitive)")
	flag.StringVar(&config.ReplaceStr, "replace", "", "String to replace with")
	flag.IntVar(&config.Workers, "workers", runtime.NumCPU(), "Number of worker goroutines")
	flag.BoolVar(&config.DryRun, "dry-run", false, "Dry run without actually replacing")
	flag.BoolVar(&config.Verbose, "verbose", false, "Verbose output")
	
	flag.Parse()
	
	if config.SearchStr == "" {
		log.Fatal("Search string cannot be empty")
	}
	
	if config.RootDir == "" {
		config.RootDir = "."
	}
	
	if config.Workers <= 0 {
		config.Workers = runtime.NumCPU()
	}
	
	fmt.Printf("Starting replacement process:\n")
	fmt.Printf("  Directory: %s\n", config.RootDir)
	fmt.Printf("  Search: '%s'\n", config.SearchStr)
	fmt.Printf("  Replace: '%s'\n", config.ReplaceStr)
	fmt.Printf("  Workers: %d\n", config.Workers)
	fmt.Printf("  Dry run: %v\n", config.DryRun)
	fmt.Println()
	
	result := &Result{}
	err := processDirectory(&config, result)
	if err != nil {
		log.Fatalf("Error processing directory: %v", err)
	}
	
	fmt.Printf("\nResults:\n")
	fmt.Printf("  Files found: %d\n", atomic.LoadInt32(&result.FilesFound))
	fmt.Printf("  Files processed: %d\n", atomic.LoadInt32(&result.FileProcessed))
	fmt.Printf("  Matches replaced: %d\n", atomic.LoadInt32(&result.Matches))
	fmt.Printf("  Errors: %d\n", atomic.LoadInt32(&result.Errors))
	
	if config.DryRun {
		fmt.Println("\nThis was a dry run. No files were modified.")
	}
}

func processDirectory(config *Config, result *Result) error {
	// Channel for file paths
	fileChan := make(chan string, 1000)
	
	// Wait group for workers
	var wg sync.WaitGroup
	
	// Start worker goroutines
	for i := 0; i < config.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			processFiles(config, result, fileChan, workerID)
		}(i)
	}
	
	// Walk directory and send files to channel
	err := filepath.Walk(config.RootDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			atomic.AddInt32(&result.Errors, 1)
			if config.Verbose {
				log.Printf("Error accessing %s: %v", path, err)
			}
			return nil
		}
		
		// Skip hidden directories and their contents based on attributes
		if info.IsDir() {
			hidden, err := isHidden(path, info)
			if err != nil {
				if config.Verbose {
					log.Printf("Error checking hidden attribute for %s: %v", path, err)
				}
			}
			
			if hidden {
				if config.Verbose {
					fmt.Printf("Skipping hidden directory: %s\n", path)
				}
				return filepath.SkipDir
			}
			return nil
		}
		
		// Skip non-regular files and hidden files
		if !info.Mode().IsRegular() {
			return nil
		}
		
		hidden, err := isHidden(path, info)
		if err != nil {
			if config.Verbose {
				log.Printf("Error checking hidden attribute for %s: %v", path, err)
			}
		}
		
		if hidden {
			if config.Verbose {
				fmt.Printf("Skipping hidden file: %s\n", path)
			}
			return nil
		}
		
		// NEW: Skip binary files
		isBinary, err := isBinaryFile(path)
		if err != nil {
			if config.Verbose {
				log.Printf("Error checking binary file %s: %v", path, err)
			}
		}

		if isBinary {
			if config.Verbose {
			  fmt.Printf("Skipping binary file: %s\n", path)
			}
			return nil
		}

		atomic.AddInt32(&result.FilesFound, 1)
		fileChan <- path
		return nil
	})
	
	close(fileChan)
	wg.Wait()
	
	return err
}

func processFiles(config *Config, result *Result, fileChan <-chan string, workerID int) {
	for filePath := range fileChan {
		err := processSingleFile(config, result, filePath)
		if err != nil && config.Verbose {
			log.Printf("Worker %d: Error processing %s: %v", workerID, filePath, err)
		}
	}
}

func processSingleFile(config *Config, result *Result, filePath string) error {
	atomic.AddInt32(&result.FileProcessed, 1)
	
	// Check if file contains the search string
	contains, matchCount, err := fileContainsString(filePath, config.SearchStr)
	if err != nil {
		atomic.AddInt32(&result.Errors, 1)
		return fmt.Errorf("checking file %s: %w", filePath, err)
	}
	
	if !contains {
		// if config.Verbose {
		// 	 fmt.Printf("No matches in: %s\n", filePath)
		// }
		return nil
	}
	
	if config.Verbose {
		fmt.Printf("Found %4d matches in: %s\n", matchCount, filePath)
	}
	
	if config.DryRun {
		// fmt.Printf("[DRY RUN] Would replace %d occurrences in: %s\n", matchCount, filePath)
		atomic.AddInt32(&result.Matches, int32(matchCount))
		return nil
	}
	
	// Perform actual replacement
	replacedCount, err := replaceInFile(filePath, config.SearchStr, config.ReplaceStr)
	if err != nil {
		atomic.AddInt32(&result.Errors, 1)
		return fmt.Errorf("replacing in file %s: %w", filePath, err)
	}
	
	atomic.AddInt32(&result.Matches, int32(replacedCount))
	fmt.Printf("Replaced %d occurrences in: %s\n", replacedCount, filePath)
	
	return nil
}

func fileContainsString(filePath, searchStr string) (bool, int, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return false, 0, err
	}
	defer file.Close()
	
	matchCount := 0
	scanner := bufio.NewScanner(file)
	
	for scanner.Scan() {
		line := scanner.Text()
		count := strings.Count(line, searchStr)
		matchCount += count
	}
	
	if err := scanner.Err(); err != nil {
		return false, 0, err
	}
	
	return matchCount > 0, matchCount, nil
}

func replaceInFile(filePath, searchStr, replaceStr string) (int, error) {
	// Create temporary file
	tempFile := filePath + ".tmp"
	
	inputFile, err := os.Open(filePath)
	if err != nil {
		return 0, err
	}
	defer inputFile.Close()
	
	outputFile, err := os.Create(tempFile)
	if err != nil {
		return 0, err
	}
	defer outputFile.Close()
	
	replacementCount := 0
	reader := bufio.NewReader(inputFile)
	writer := bufio.NewWriter(outputFile)
	
	for {
		line, err := reader.ReadString('\n')
		if err != nil && err != io.EOF {
			return replacementCount, err
		}
		
		// Perform replacement on the line (excluding newline character)
		var lineContent string
		if strings.HasSuffix(line, "\n") {
			lineContent = line[:len(line)-1]
		} else {
			lineContent = line
		}
		
		newLineContent := strings.ReplaceAll(lineContent, searchStr, replaceStr)
		
		// Count replacements
		count := (len(lineContent) - len(strings.ReplaceAll(lineContent, searchStr, ""))) / len(searchStr)
		replacementCount += count
		
		// Write the processed line
		if _, writeErr := writer.WriteString(newLineContent); writeErr != nil {
			return replacementCount, writeErr
		}
		
		// Add appropriate newline
		if err == nil {
			// Normal line - use system-appropriate newline
			if _, writeErr := writer.WriteString(getNewline()); writeErr != nil {
				return replacementCount, writeErr
			}
		}
		
		if err == io.EOF {
			break
		}
	}
	
	if err := writer.Flush(); err != nil {
		return replacementCount, err
	}
	
	// Close files before renaming
	inputFile.Close()
	outputFile.Close()
	
	// Replace original file with temporary file
	if err := os.Rename(tempFile, filePath); err != nil {
		return replacementCount, err
	}
	
	return replacementCount, nil
}

// getNewline returns the appropriate newline character for the current platform
func getNewline() string {
	// On Windows, use \r\n, otherwise use \n
	if runtime.GOOS == "windows" {
		return "\r\n"
	}
	return "\n"
}

// isHidden checks if a file or directory is hidden based on system attributes
func isHidden(path string, info os.FileInfo) (bool, error) {
	// Always skip current and parent directory entries
	name := info.Name()
	if name == "." || name == ".." {
		return false, nil
	}
	
	return isHiddenDir(path, info)
}


