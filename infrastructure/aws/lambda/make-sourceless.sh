#!/bin/bash
# Usage: make-sourceless <dir>
#
# Shrink the Python packages under <dir> by making them load from bytecode
# alone. Each module's .pyc goes where its .py was, the place Python loads a
# module from when the source is missing.
#
# python3 must be the Lambda runtime's Python, because a .pyc loads only on the
# Python version that wrote it. The Dockerfile's reqs stage checks that it is.
set -euo pipefail
# `globstar` lets ** match at any depth, because the Lambda image does not
# include the `find` utility. `dotglob` lets the globs match names that start
# with a dot, like `find` does, so a module in a hidden directory is included
# in the matches.
shopt -s globstar dotglob

# Delete the tests directories before compiling, so that a test file that does
# not compile cannot fail the build. Also delete any __pycache__ directories,
# which a wheel may include. Each file in one caches a .py file's bytecode, and
# Python ignores it once the .py is deleted, so shipping them would count
# toward Lambda's limit on the bundle's unzipped size, although nothing would
# load them.
rm -rf "$1"/**/__pycache__/ "$1"/**/tests/

# Fail the build on a .py that does not compile, because its module cannot
# load on Lambda either, and a bundle without it would fail only when something
# imports the module.
python3 -m compileall -b -q -j0 "$1"

# Delete the sources last, because compileall reads them. The glob also
# matches a directory whose name ends in .py, and the bundle may need the files
# in it, so rm runs without -r and fails the build on such a directory.
rm -f "$1"/**/*.py
