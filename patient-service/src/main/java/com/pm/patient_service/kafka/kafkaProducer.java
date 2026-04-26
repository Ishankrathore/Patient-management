package com.pm.patient_service.kafka;

import com.pm.patient_service.model.Patient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import patient.events.PatientEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
@Service
public class kafkaProducer{
    private static final Logger log = LoggerFactory.getLogger(
            kafkaProducer.class);
    private final KafkaTemplate<String, byte[]> kafkaTemplate;

    public kafkaProducer(KafkaTemplate<String, byte[]> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }
public void sendEvent(Patient patient){
    PatientEvent event = PatientEvent.newBuilder()
            .setPatientId(patient.getId().toString())
            .setName(patient.getName())
            .setEmail(patient.getEmail())
            .setEventType("PATIENT_CREATED")
            .build();
    try {
        kafkaTemplate.send("patient", event.toByteArray());
    }catch (Exception e) {
        log.error("Error sending PatientCreated event: {}", event, e);
    }

}
}
