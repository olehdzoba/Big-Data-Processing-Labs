#!/usr/bin/env bash
# This program should take an fileIn as first parameter
# It takes the input text file and outputs the 5 most common word bigrams (https://en.wikipedia.org/wiki/Bigram) in the file.
# Your solution should be case insensitive.
#
# example: when `./bigrams.sh ../data/myBook/01-chapter1.txt' is ran the output should look like this:
#   3 the     little
#   3 little  blind
#   3 blind   text
#   2 the     word
#   2 the     copy

# Check if filename is provided
if [ -z $1 ]; then
  echo "Usage: $0 [filename] - filename of the input file"
  exit 1
fi

if [ ! -e $1 ]; then
  echo "File does not exist"
  exit
fi 

words=($(tr '[:upper:]' '[:lower:]' < $1 | sed "s/[^a-z0-9']/\n/g" | grep -v '^$'))
len=${#words[@]}


for ((i=0; i<len-1; i++)); do
  echo "${words[i]} ${words[i+1]}"
done | sort | uniq -c | sort -rn | head -n 5

