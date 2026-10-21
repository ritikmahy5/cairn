#!/usr/bin/env bash
# Run the points of a simulation configuration as a Slurm job array, one
# point per task. Each task writes results/<experiment>/<run-id>/ under
# RESULTS and its own log, including the peak memory it used, so later
# sweeps can ask for what they need.
#
#   cd <a copy of the repository with linux bin/, bench/ and traces/> && mkdir -p logs
#   n=$(bin/cairn-sim points bench/configs/fault-recovery/reference.yaml | wc -l)
#   CONFIG=bench/configs/fault-recovery/reference.yaml RESULTS=$PWD/results \
#     sbatch --array=1-$n --mem=8G deploy/slurm/des-sweep.sbatch
#
# Run ids carry the sweep point and a tag of the resolved configuration, so
# tasks of one array never write the same directory.
#
#SBATCH --job-name=cairn-des
#SBATCH --partition=short
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=8G
#SBATCH --time=04:00:00
#SBATCH --output=logs/%x-%A_%a.log
set -euo pipefail

: "${CONFIG:?set CONFIG to the configuration to run}"
: "${RESULTS:?set RESULTS to the directory that holds results/<experiment>/}"
point=${SLURM_ARRAY_TASK_ID:?submit as an array job, one task per point}
cd "${SLURM_SUBMIT_DIR:-.}"
echo "point $point of $CONFIG on $(hostname), $(nproc) CPUs"
usage=$(mktemp)
status=0
/usr/bin/time -v -o "$usage" bin/cairn-sim run -point "$point" -results "$RESULTS" \
	-notes "slurm job ${SLURM_ARRAY_JOB_ID:-?}_$point" "$CONFIG" || status=$?
grep -E 'Maximum resident set size|Elapsed \(wall clock\)' "$usage" || true
rm -f "$usage"
exit "$status"
