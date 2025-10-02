string replacer

Usage of replacer:
  -dir string
        Root directory to search (default ".")
  -dry-run
        Dry run without actually replacing
  -replace string
        String to replace with
  -search string
        String to search for (case-sensitive)
  -verbose
        Verbose output
  -workers int
        Number of worker goroutines (default 4)

example:
  replacer -search "frida" -replace "panda" -dry-run -verbose -dir /mnt/workspace/frida/frida-patch