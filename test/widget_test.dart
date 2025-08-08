// This is a basic Flutter widget test.
//
// To perform an interaction with a widget in your test, use the WidgetTester
// utility in the flutter_test package. For example, you can send tap and scroll
// gestures. You can also use WidgetTester to find child widgets in the widget
// tree, read text, and verify that the values of widget properties are correct.

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:solar_controller/main.dart';

void main() {
  testWidgets('Solar Controller app smoke test', (WidgetTester tester) async {
    // Build our app and trigger a frame.
    await tester.pumpWidget(const SolarControllerApp());

    // Since the app loads with a splash screen and requires authentication,
    // we should at least verify the app builds without errors
    expect(find.byType(MaterialApp), findsOneWidget);

    // The app will show either SplashScreen, LoginScreen or HomeScreen
    // depending on the auth state, so we just verify it builds successfully
  });
}
