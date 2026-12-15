#!/bin/bash

# Same build as .github/workflows/handin.yml:
# latexmk runs BibTeX and as many LaTeX passes as needed,
# -shell-escape lets the svg package run Inkscape
compile() {
    cd "$1" || return 1
    # Remove stale generated files so everything is rebuilt from source
    rm -f main.aux main.bbl main.blg main.fdb_latexmk main.fls
    rm -rf svg-inkscape
    latexmk -xelatex -shell-escape -synctex=1 -interaction=nonstopmode -halt-on-error -file-line-error main.tex &&
        rm -f *.aux *.log *.out *.synctex.gz *.xdv
}

if [ "$1" == "reflection" ]; then
    compile /reflection
elif [ "$1" == "groupreport" ]; then
    compile /groupreport
else
    compile /reflection
    compile /groupreport
fi
