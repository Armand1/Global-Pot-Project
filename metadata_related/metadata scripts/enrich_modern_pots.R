#!/usr/bin/env Rscript
# Modern Pots Metadata Enrichment Script
#
# Enriches master_metadata.csv records with prefix "m_" using data from
# "modern pots.csv". Only fills empty fields, never overwrites existing data.
#
# Usage: Rscript enrich_modern_pots.R

library(readr)
library(dplyr)
library(stringr)

# File paths
master_csv <- "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata.csv"
modern_csv <- "/Users/armandleroi/Documents/Global-Pot-Project/data/additional_data/modern pots.csv"
backup_csv <- "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata_backup_before_modern_enrichment.csv"

cat("Modern Pots Metadata Enrichment\n")
cat("================================\n\n")

# Load data
cat("Loading datasets...\n")
master_df <- read_csv(master_csv, show_col_types = FALSE)
modern_df <- read_csv(modern_csv, show_col_types = FALSE)

cat(sprintf("Loaded master metadata: %d rows\n", nrow(master_df)))
cat(sprintf("Loaded modern pots data: %d rows\n", nrow(modern_df)))

# Create backup
cat(sprintf("Creating backup at %s\n", backup_csv))
write_csv(master_df, backup_csv)

# Prepare modern data for enrichment
cat("\nPreparing enrichment data...\n")

# Create proper gpp_no with m_ prefix to match master data
modern_enriched <- modern_df %>%
  mutate(
    gpp_no_master = paste0("m_", mgp_no),

    # region_made_found from location_made
    region_made_found_new = location_made,

    # dimensions from height_cm, handles_number, size_class
    dimensions_new = case_when(
      !is.na(height_cm) & !is.na(handles_number) & !is.na(size_class) ~
        sprintf("height: %s cm; handles: %s; size: %s", height_cm, handles_number, size_class),
      !is.na(height_cm) & !is.na(handles_number) ~
        sprintf("height: %s cm; handles: %s", height_cm, handles_number),
      !is.na(height_cm) & !is.na(size_class) ~
        sprintf("height: %s cm; size: %s", height_cm, size_class),
      !is.na(height_cm) ~
        sprintf("height: %s cm", height_cm),
      TRUE ~ ""
    ),

    # description from comments
    description_new = ifelse(is.na(comments) | comments == "", "", as.character(comments)),

    # source from source + specific_source
    source_new = case_when(
      !is.na(source) & !is.na(specific_source) & source != "" & specific_source != "" ~
        paste(source, specific_source, sep = "; "),
      !is.na(source) & source != "" ~ as.character(source),
      !is.na(specific_source) & specific_source != "" ~ as.character(specific_source),
      TRUE ~ ""
    ),

    # technique - wheel-thrown for pottery
    technique_new = "wheel-thrown"
  ) %>%
  select(gpp_no_master, region_made_found_new, dimensions_new, description_new, source_new, technique_new)

cat("\nEnriching master metadata...\n")

# Filter to m_ records only
m_records <- master_df %>% filter(str_starts(gpp_no, "m_"))
cat(sprintf("Found %d m_ records in master data\n", nrow(m_records)))

# Merge with enrichment data
merged <- m_records %>%
  left_join(modern_enriched, by = c("gpp_no" = "gpp_no_master"))

matches <- sum(!is.na(merged$region_made_found_new))
cat(sprintf("Matched %d records with modern pots data\n", matches))

# Initialize enrichment tracking
enrichment_counts <- list()

# Helper function to enrich a field
enrich_field <- function(df, field_name, new_field_name) {
  # Count rows where original field is empty and new field has data
  empty_original <- is.na(df[[field_name]]) | df[[field_name]] == ""
  has_new_data <- !is.na(df[[new_field_name]]) & df[[new_field_name]] != ""
  to_enrich <- empty_original & has_new_data

  count <- sum(to_enrich, na.rm = TRUE)

  if (count > 0) {
    # Get the records to update
    records_to_update <- df[to_enrich, ]

    # Update master dataframe row by row to avoid indexing issues
    for (i in 1:nrow(records_to_update)) {
      gpp_id <- records_to_update$gpp_no[i]
      new_value <- records_to_update[[new_field_name]][i]

      # Skip if gpp_id is missing or new_value is missing
      if (!is.na(gpp_id) && !is.na(new_value) && new_value != "") {
        master_df[master_df$gpp_no == gpp_id & !is.na(master_df$gpp_no), field_name] <<- new_value
      }
    }
  }

  return(count)
}

# Enrich each field
enrichment_counts$region_made_found <- enrich_field(merged, "region_made_found", "region_made_found_new")
enrichment_counts$dimensions <- enrich_field(merged, "dimensions", "dimensions_new")
enrichment_counts$description <- enrich_field(merged, "description", "description_new")
enrichment_counts$source <- enrich_field(merged, "source", "source_new")
enrichment_counts$technique <- enrich_field(merged, "technique", "technique_new")

# Save enriched data
cat(sprintf("\nSaving enriched data to %s\n", master_csv))
write_csv(master_df, master_csv)

# Report results
cat("\n", rep("=", 50), "\n", sep="")
cat("ENRICHMENT COMPLETE\n")
cat(rep("=", 50), "\n", sep="")
cat("Fields enriched:\n")
for (field in names(enrichment_counts)) {
  cat(sprintf("  %s: %d records\n", field, enrichment_counts[[field]]))
}
cat(sprintf("\nTotal master records: %d\n", nrow(master_df)))
cat(sprintf("Backup saved to: %s\n", backup_csv))