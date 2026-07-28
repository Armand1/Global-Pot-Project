#!/usr/bin/env Rscript
# Rename meiping gpp_no from mpXXX to mp_XXX format
#
# Changes all records with collection="meiping" from mpXXX to mp_XXX format
# to align with manifest entries
#
# Usage: Rscript rename_meiping_gpp_nos.R

library(readr)
library(dplyr)
library(stringr)

# File paths
master_csv <- "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata.csv"
backup_csv <- "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata_backup_before_meiping_rename.csv"

cat("Meiping gpp_no Rename Script\n")
cat("============================\n\n")

# Load data
cat("Loading master metadata...\n")
master_df <- read_csv(master_csv, show_col_types = FALSE)
cat(sprintf("Loaded: %d rows\n", nrow(master_df)))

# Create backup
cat(sprintf("Creating backup at %s\n", backup_csv))
write_csv(master_df, backup_csv)

# Identify meiping records with mpXXX format (no underscore)
meiping_pattern <- master_df %>%
  filter(
    collection == "meiping" &
    str_detect(gpp_no, "^mp[0-9]+$")  # mp followed by digits, no underscore
  )

cat(sprintf("\nFound %d meiping records with mpXXX format\n", nrow(meiping_pattern)))

if (nrow(meiping_pattern) > 0) {
  # Show examples before rename
  cat("\nExamples before rename:\n")
  head(meiping_pattern, 5) %>%
    select(gpp_no, collection) %>%
    print()

  # Perform the rename: mpXXX -> mp_XXX
  master_df <- master_df %>%
    mutate(
      gpp_no = case_when(
        collection == "meiping" & str_detect(gpp_no, "^mp[0-9]+$") ~
          str_replace(gpp_no, "^mp([0-9]+)$", "mp_\\1"),
        TRUE ~ gpp_no
      )
    )

  # Verify the rename worked
  renamed_records <- master_df %>%
    filter(collection == "meiping" & str_detect(gpp_no, "^mp_[0-9]+$"))

  cat(sprintf("\nAfter rename: %d records now have mp_XXX format\n", nrow(renamed_records)))

  # Show examples after rename
  cat("\nExamples after rename:\n")
  head(renamed_records, 5) %>%
    select(gpp_no, collection) %>%
    print()

  # Save updated data
  cat(sprintf("\nSaving updated data to %s\n", master_csv))
  write_csv(master_df, master_csv)

  cat("\n", rep("=", 50), "\n", sep="")
  cat("RENAME COMPLETE\n")
  cat(rep("=", 50), "\n", sep="")
  cat(sprintf("Renamed %d meiping records from mpXXX to mp_XXX format\n", nrow(meiping_pattern)))
  cat(sprintf("Total master records: %d\n", nrow(master_df)))
  cat(sprintf("Backup saved to: %s\n", backup_csv))

} else {
  cat("No meiping records with mpXXX format found - nothing to rename.\n")
}