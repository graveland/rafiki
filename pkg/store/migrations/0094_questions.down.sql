-- Reverse 0094_questions. The thread references the question, so it goes first;
-- dropping each table drops its own indexes with it.
DROP TABLE IF EXISTS conversations.question_event;
DROP TABLE IF EXISTS conversations.question;
