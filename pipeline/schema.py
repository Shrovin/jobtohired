"""Survey v1 schema contract: clean column names + header checks."""
import csv

# The 8 "what helps get hired" factors (code, keyword in the header)
FACTORS = [
    ("referrals", "employee referrals"),
    ("many_applications", "applying to many jobs"),
    ("certifications", "certifications"),
    ("degree", "a relevant degree"),
    ("experience", "work experience"),
    ("projects", "personal projects"),
    ("tailored_cv", "a cv tailored"),
    ("interview_skills", "interview skills"),
]

# The 6 "what makes the market harder" factors
MARKET = [
    ("ai", "ai and automation"),
    ("fewer_junior", "fewer junior"),
    ("economy", "the economy and cost of living"),
    ("conflicts", "global conflicts"),
    ("visa", "visa and work permit"),
    ("applicant_volume", "too many applicants"),
]


def grid(prefix, question_keyword, items):
    """One clean column per grid row, e.g. seek_help_certifications."""
    return [(f"{prefix}_{code}", [question_keyword, f"[{label}"]) for code, label in items]


# (clean name, keywords the raw header must contain), in column order
SCHEMA = [
    ("submitted_at", ["timestamp"]),
    ("consent", ["agree to take part"]),
    ("role_raw", ["best describes you"]),
    # Job seeker path (also answered by "wants a change")
    ("seek_time_looking", ["how long have you been looking"]),
    ("seek_applications", ["applied to in this search"]),
    ("seek_channels_used", ["channels have you used to apply"]),
    ("seek_hardest_part", ["hardest part"]),
    ("seek_interviews", ["led to an interview"]),
    ("seek_referrals", ["referrals have you had"]),
    ("seek_improvements", ["improve your chances in the last 12 months"]),
    *grid("seek_help", "helps someone get hired", FACTORS),
    *grid("market", "making the job market harder", MARKET),
    ("seek_stress", ["how stressful"]),
    # Wants a change path
    ("change_tenure", ["in your current job"]),
    ("change_reason", ["reason you want to change"]),
    ("change_field", ["same field or a different one"]),
    # Recently hired path
    ("hired_search_length", ["how long did your job search take"]),
    ("hired_applications", ["before getting the offer"]),
    ("hired_channels_used", ["channels did you use during your search"]),
    ("hired_channel", ["channel led to the job you got"]),
    ("hired_what_helped", ["helped you most to get this job"]),
    ("hired_improvements", ["improve your chances during your search"]),
    *grid("hired_help", "helps someone get hired", FACTORS),
    ("hired_job_wanted", ["is this the job you wanted"]),
    # Recruiter path
    ("rec_applications_per_role", ["applications do you receive for one role"]),
    *grid("rec_help", "help a candidate get hired", FACTORS),
    ("rec_ai_screening", ["screen cvs"]),
    ("rec_reject_reasons", ["reject a cv quickly"]),
    ("rec_tip", ["one tip"]),
    # Candidate ending
    ("cand_country", ["which country are you based in"]),
    ("cand_industry", ["which industry are you in"]),
    ("cand_role_type", ["what kind of role is it"]),
    ("cand_experience", ["years of work experience"]),
    ("cand_age_band", ["your age band"]),
    # Recruiter ending
    ("rec_country", ["which country are you based in"]),
    ("rec_industry", ["which industry do you hire for"]),
    ("rec_role_type", ["kind of roles do you mostly hire for"]),
    ("rec_experience", ["years of work experience"]),
    ("rec_age_band", ["your age band"]),
]

CLEAN_NAMES = [name for name, _ in SCHEMA]


def normalize(text):
    """Lowercase and collapse all spaces and line breaks."""
    return " ".join(text.lower().split())


def read_raw_header(path):
    """Read the first row of the raw CSV exactly as Google wrote it."""
    with open(path, newline="", encoding="utf-8") as f:
        return next(csv.reader(f))


def validate_header(header):
    """Return a list of problems. Empty list = the file matches survey v1."""
    if len(header) != len(SCHEMA):
        return [f"Expected {len(SCHEMA)} columns, found {len(header)}"]
    problems = []
    for i, (name, keywords) in enumerate(SCHEMA):
        clean = normalize(header[i])
        missing = [k for k in keywords if k not in clean]
        if missing:
            problems.append(f"Column {i} ({name}): expected {missing}, found '{header[i]}'")
    return problems


if __name__ == "__main__":
    from pathlib import Path

    path = Path(__file__).parent / "_data" / "bronze_latest.csv"
    problems = validate_header(read_raw_header(path))
    if problems:
        print("SCHEMA CHECK FAILED:")
        for p in problems:
            print(" -", p)
    else:
        print(f"Schema check passed: all {len(SCHEMA)} columns match survey v1.")