import os
import sys

def find_files(root_dir, target):
    for dirpath, dirnames, filenames in os.walk(root_dir):
        for f in filenames:
            if target in f:
                print(os.path.join(dirpath, f))

if __name__ == "__main__":
    find_files(sys.argv[1], sys.argv[2])
