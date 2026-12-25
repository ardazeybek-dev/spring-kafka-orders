package com.ardazeybek.order;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** What the HTTP API answers. Orders are accepted without a broker, so none is started. */
@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:controller-test",
        "spring.kafka.bootstrap-servers=localhost:1",
        "spring.kafka.admin.auto-create=false",
        "spring.kafka.listener.auto-startup=false"})
@AutoConfigureMockMvc
@DirtiesContext
class OrderControllerTest {

    @Autowired
    private MockMvc mvc;

    @Test
    void acceptsTheLongestProductIdThatCanBeStored() throws Exception {
        create("\"" + "x".repeat(255) + "\"", "1")
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    void refusesAProductIdThatCannotBeStored() throws Exception {
        create("\"" + "x".repeat(256) + "\"", "1").andExpect(status().isBadRequest());
    }

    @Test
    void refusesMissingAndImpossibleValues() throws Exception {
        create("null", "1").andExpect(status().isBadRequest());
        create("\"  \"", "1").andExpect(status().isBadRequest());
        create("\"KEYBOARD\"", "0").andExpect(status().isBadRequest());
        create("\"KEYBOARD\"", "99999999999").andExpect(status().isBadRequest());
        create("\"KEYBOARD\"", "1.9").andExpect(status().isBadRequest());
    }

    @Test
    void answersNotFoundForAnUnknownOrder() throws Exception {
        mvc.perform(get("/orders/999999")).andExpect(status().isNotFound());
    }

    private ResultActions create(String productId, String quantity) throws Exception {
        return mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON)
                .content("{\"productId\": " + productId + ", \"quantity\": " + quantity + "}"));
    }
}
