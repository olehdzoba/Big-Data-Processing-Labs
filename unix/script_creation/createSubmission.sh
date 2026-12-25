#!/usr/bin/env bash
# The Unix assignment is almost over, time to create a submission.
# You could create a zip folder by hand. Just place the '.sh' files in there, but where's the fun in that.
# Let's create a script that does this for us.
# This script should take an output name as first parameter
# If called in a directory it should recursively find all the .sh files and add them to a zip
# Zip should only contain .sh files and no folders.

# Write code below

if [ -z $1 ]; then
  echo "Usage: $0 [filename] - filename of the output zip"
  exit
fi 

if [ -e $1 ]; then
  echo "File $1 already exists"
  exit
fi

# zip: -@ for read from stdin, -j for not including folders
find -name "*.sh" | zip $1 -@ -j 

# To submit on CPM, run from the parent directory (unix).
