#!/usr/bin/env bash
# ---- MY AMAZING BOOK ----
cd ./../data/myBook/ || exit

# -- Q1 --
echo "-- Q1 --"
# Write a pipeline that for the current directory prints the 10 most common letters in all text files.
# Your pipeline should be case insensitive and ignore punctuation and space characters.
# Example output:
# 309 e
# 229 t

# filter all mime=text/plain files > concat them > lowercase > split into characters > count each character > sort by count (descending order) > print top 10  

mostCommonLetters=$(find . -maxdepth 1 -type f | \
  xargs file --mime-type | grep text/plain | \
  cut -d: -f1 | xargs cat | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z]//g' | sed 's/./&\n/g' | \
  sort | uniq -c | sort -rn | head -n 10)
# Prints the mostCommonLetters
echo "Most common letters in my book:"
echo "$mostCommonLetters"

# -- Q2 --
# Write a pipeline that finds the number of words in the book that have been used only once.
# Your pipeline should be case insensitive
echo "-- Q2 --"
# BUG: considers "didn" a work => comes from splitting "didn't" on '
onlyOnce=$(cat *.txt | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9]/ /g' | sed 's/\b/\n/g' | sort | uniq -c | awk '$1 == 1' | wc -l)
echo "Words used only once:"
echo "$onlyOnce"

cd ../../pipelines/ || exit