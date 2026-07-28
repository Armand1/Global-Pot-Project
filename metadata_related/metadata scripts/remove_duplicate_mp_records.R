#!/usr/bin/env Rscript
# Remove duplicate mp_ records labeled as "modern_greek_pots"
#
# Deletes all mp_ records with collection="modern_greek_pots" EXCEPT mp_355
# which appears to be the only non-duplicate that should be preserved for examination
#
# Usage: Rscript remove_duplicate_mp_records.R

library(readr)
library(dplyr)
library(stringr)

# File paths
master_csv <- "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata.csv"
backup_csv <- "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata_backup_before_mp_duplicate_removal.csv"

cat("Remove Duplicate mp_ Records Script\n")
cat("===================================\n\n")

# Load data
cat("Loading master metadata...\n")
master_df <- read_csv(master_csv, show_col_types = FALSE)
cat(sprintf("Loaded: %d rows\n", nrow(master_df)))

# Create backup
cat(sprintf("Creating backup at %s\n", backup_csv))
write_csv(master_df, backup_csv)

# Identify duplicate mp_ records to remove
duplicates_to_remove <- master_df %>%
  filter(
    collection == "modern_greek_pots" &
    str_detect(gpp_no, "^mp_[0-9]+$") &
    gpp_no != "mp_355"  # Preserve mp_355 for examination
  )

cat(sprintf("\nFound %d duplicate mp_ records to remove\n", nrow(duplicates_to_remove)))

# Show examples of what will be removed
if (nrow(duplicates_to_remove) > 0) {
  cat("\nExamples of records to be removed:\n")
  head(duplicates_to_remove, 5) %>%
    select(gpp_no, collection, accession_number) %>%
    print()

  cat("\nPreserving mp_355 for examination:\n")
  mp_355 <- master_df %>% filter(gpp_no == "mp_355")
  if (nrow(mp_355) > 0) {
    mp_355 %>%
      select(gpp_no, collection, accession_number, original_filename) %>%
      print()
  } else {
    cat("mp_355 not found!\n")
  }

  # Remove the duplicates
  master_df_cleaned <- master_df %>%
    filter(!(
      collection == "modern_greek_pots" &
      str_detect(gpp_no, "^mp_[0-9]+$") &
      gpp_no != "mp_355"
    ))

  rows_removed <- nrow(master_df) - nrow(master_df_cleaned)

  cat(sprintf("\nRemoved %d rows\n", rows_removed))
  cat(sprintf("Remaining rows: %d\n", nrow(master_df_cleaned)))

  # Verify what's left
  remaining_mp_modern_greek <- master_df_cleaned %>%
    filter(collection == "modern_greek_pots" & str_detect(gpp_no, "^mp_"))

  cat(sprintf("Remaining mp_ records with modern_greek_pots: %d\n", nrow(remaining_mp_modern_greek)))

  if (nrow(remaining_mp_modern_greek) > 0) {
    cat("Preserved record(s):\n")
    remaining_mp_modern_greek %>%
      select(gpp_no, collection, accession_number, original_filename) %>%
      print()
  }

  # Save cleaned data
  cat(sprintf("\nSaving cleaned data to %s\n", master_csv))
  write_csv(master_df_cleaned, master_csv)

  cat("\n", rep("=", 50), "\n", sep="")
  cat("DUPLICATE REMOVAL COMPLETE\n")
  cat(rep("=", 50), "\n", sep="")
  cat(sprintf("Removed %d duplicate mp_ records\n", rows_removed))
  cat("Preserved mp_355 for examination\n")
  cat(sprintf("Final record count: %d\n", nrow(master_df_cleaned)))
  cat(sprintf("Backup saved to: %s\n", backup_csv))

} else {
  cat("No duplicate mp_ records found to remove.\n")
}