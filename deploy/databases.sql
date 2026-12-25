-- One database per service. No service reads another one's tables.
CREATE DATABASE checkout;
CREATE DATABASE payments;
CREATE DATABASE notifications;
