#!/bin/sh
# Copies the shared test vectors of the link repository into testdata/vectors
# and rewrites the checksum list SHA256SUMS next to them.
#
# usage: tools/sync-vectors.sh PATH-TO-LINK-CHECKOUT
#
# Only the *.linkvec files of PATH/vectors are copied (the generators and the
# third-party files stay behind). The Go test fails on a file that is missing
# from the list, missing on disk, or whose sha256 differs from the list.
set -eu

if [ "$#" -ne 1 ] || [ ! -d "$1/vectors" ]; then
	echo "usage: $0 PATH-TO-LINK-CHECKOUT (the folder that holds vectors/)" >&2
	exit 2
fi

here=$(cd "$(dirname "$0")/.." && pwd)
dest="$here/testdata/vectors"
mkdir -p "$dest"
rm -f "$dest"/*.linkvec "$dest"/SHA256SUMS
cp "$1"/vectors/*.linkvec "$dest"/

cd "$dest"
if command -v shasum >/dev/null 2>&1; then
	shasum -a 256 *.linkvec >SHA256SUMS
else
	sha256sum *.linkvec >SHA256SUMS
fi
echo "copied $(ls -1 *.linkvec | wc -l | tr -d ' ') files into $dest"

# vectors/noise holds the one entry of the cacophony file for the protocol name of spec
# section 10.1, with its README and its own SHA256SUMS: data of another project, copied
# as it is and never edited. The Go test checks the hash before it reads the entry.
if [ -d "$1/vectors/noise" ]; then
	rm -rf "$dest/noise"
	mkdir -p "$dest/noise"
	cp "$1"/vectors/noise/*.json "$1"/vectors/noise/README.md "$1"/vectors/noise/SHA256SUMS "$dest/noise"/
	echo "copied the Noise entry into $dest/noise"
fi

# vectors/pending holds files that no runner of the 16-file checks reads (the MQTT
# function cases); its copy and its own checksum list stay in a subfolder.
if [ -d "$1/vectors/pending" ]; then
	rm -rf "$dest/pending"
	mkdir -p "$dest/pending"
	cp "$1"/vectors/pending/*.linkvec "$dest/pending"/
	cd "$dest/pending"
	if command -v shasum >/dev/null 2>&1; then
		shasum -a 256 *.linkvec >SHA256SUMS
	else
		sha256sum *.linkvec >SHA256SUMS
	fi
	echo "copied $(ls -1 *.linkvec | wc -l | tr -d ' ') pending file into $dest/pending"
fi
