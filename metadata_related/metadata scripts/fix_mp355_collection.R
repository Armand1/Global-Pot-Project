#!/usr/bin/env Rscript
# Fix mp_355 collection label from modern_greek_pots to meiping
#
# User confirmed mp_355 is actually a meiping vessel
#
# Usage: Rscript fix_mp355_collection.R

library(readr)
library(dplyr)
library(stringr)

# File paths
master_csv <- "/Users/armandleroi/Documents/Global-Pot-Project/data/master_metadata.csv"

cat("Fix mp_355 Collection Label\n")
cat("===========================\n\n")

# Load data
cat("Loading master metadata...\n")
master_df <- read_csv(master_csv, show_col_types = FALSE)

# Show current mp_355 record
current_mp355 <- master_df %>% filter(gpp_no == "mp_355")
cat("Current mp_355 record:\n")
print(current_mp355 %>% select(gpp_no, collection))

# Fix the collection
master_df <- master_df %>%
  mutate(
    collection = case_when(
      gpp_no == "mp_355" ~ "meiping",
      TRUE ~ collection
    )
  )

# Verify the change
updated_mp355 <- master_df %>% filter(gpp_no == "mp_355")
cat("\nUpdated mp_355 record:\n")
print(updated_mp355 %>% select(gpp_no, collection))

# Save the fix
cat("\nSaving corrected data...\n")
write_csv(master_df, master_csv)

# Final verification
final_counts <- master_df %>%
  filter(str_detect(gpp_no, "^mp_")) %>%
  count(collection) %>%
  arrange(collection)

cat("\nFinal mp_ record counts by collection:\n")
print(final_counts)

cat("\n✅ mp_355 collection corrected from modern_greek_pots to meiping\n")
cat("All meiping records now properly classified!\n")