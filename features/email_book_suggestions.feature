Feature: Email book suggestions
  DontForget reads suggestions from Kafka and emails each one to the Emailer.

  Scenario: a suggestion on Kafka is emailed
    Given the Emailer is running
    And DontForget is reading the suggestions topic
    When a suggestion is published to the topic
    Then the Emailer receives the email
