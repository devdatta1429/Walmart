# Install Neon CLI
npm install -g neon@latest

# Initialize Neon
neon init

# Login
neon login

# Check project status
neon status

# List databases
neon databases list

# Create database
neon databases create --name walmart_db

# Connect to database
neon psql --database-name walmart_db

# ------------------------------------------------------

-- Current database and user
SELECT current_database(), current_user;

-- PostgreSQL version
SELECT version();

-- List databases
SELECT datname FROM pg_database;

-- List tables
\dt

-- List schemas
\dn

-- List users
\du

-- Switch database
\c neondb

-- Exit
\q

-- List all databases
SELECT datname FROM pg_database;

-- Check current database
SELECT current_database();

-- Check current user
SELECT current_user;

-- Check PostgreSQL version
SELECT version();
